"""Concurrent SQL sessions inside the Spark application of one Livy session.

Livy runs the statements of a session one at a time, and a second Livy session
would be a second Spark application, which OpenIVM refuses as a writer. Local
Livy is patched to run model SQL on several threads; Fabric's cannot be. Here a
small Scala program in the driver owns the threads and one ``spark.newSession()``
per worker. One Python thread sends new SQL to it and collects finished results
in short Livy statements.

Livy can lose a statement or its result. The program runs an identifier once and
keeps a result until it is acknowledged, so a control statement can always be
sent again without running any SQL twice.
"""
import base64
import json
import logging
import re
import threading
import time
from concurrent.futures import Future
from dataclasses import dataclass, field
from uuid import uuid4

import requests

# Longest time one control statement waits in the driver for a result. SQL
# queued meanwhile goes out with the next one.
WAIT_MS = 1000
# Workers queue their next SQL just after they receive a result.
QUEUE_PAUSE_S = 0.1
OUTAGE_S = 600
# Polls that may miss a statement before it is sent again.
MISSING_POLLS = 6
# A JVM string constant holds at most 65535 bytes.
LITERAL_CHUNK = 60000
REPLY = re.compile('__IVM_DS__([A-Za-z0-9+/=]*)__')

# Scala 2.12 and 2.13. Livy feeds a statement to the interpreter line by line,
# so only the last line of the object may complete it.
PROGRAM = r'''object __NAME__ {
  import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
  import java.util.concurrent.{ConcurrentHashMap, Executors, Future, ThreadFactory}
  import org.apache.spark.sql.SparkSession

  private val root: SparkSession = spark
  private val json = new ObjectMapper()
  private val sessions = new ConcurrentHashMap[String, SparkSession]()
  private val tasks = new ConcurrentHashMap[String, Future[_]]()
  private val done = new java.util.LinkedHashMap[String, String]()
  private val pool = Executors.newFixedThreadPool(__THREADS__, new ThreadFactory {
    override def newThread(task: Runnable): Thread = {
      val thread = new Thread(task, "ivm-ds-model")
      thread.setDaemon(true)
      thread
    }
  })

  // newSession() drops what was SET on the Livy session. Settings that Spark
  // refuses to change at run time are the application's and already shared.
  private def open(): SparkSession = {
    val created = root.newSession()
    root.conf.getAll.foreach { case (key, value) =>
      if (!created.conf.getOption(key).contains(value)) scala.util.Try(created.conf.set(key, value))
    }
    created
  }

  // JSON values as Livy's SQL interpreter returns them; other types as text.
  private def cell(value: Any): Any = value match {
    case null | _: String | _: Boolean | _: java.lang.Number => value
    case other => other.toString
  }

  private def finish(id: String, key: String, value: Any, seconds: Double): Unit = {
    val result = new java.util.LinkedHashMap[String, Any]()
    result.put("id", id)
    result.put(key, value)
    result.put("seconds", seconds)
    val text = json.writeValueAsString(result)
    done.synchronized { done.putIfAbsent(id, text); done.notifyAll() }
  }

  private def execute(id: String, worker: String, sql: String): Unit = {
    val started = System.nanoTime()
    def seconds = (System.nanoTime() - started) / 1e9
    try Console.withOut(System.err) {
      root.sparkContext.setJobGroup(id, sql.take(200), true)
      // Without an allocation file, each pool gets a fair share of the cores.
      root.sparkContext.setLocalProperty("spark.scheduler.pool", worker)
      val session = sessions.computeIfAbsent(worker, (_: String) => open())
      finish(id, "rows", session.sql(sql).collect().map(_.toSeq.map(cell).toArray[Any]), seconds)
    } catch {
      case error: Throwable =>
        finish(id, "error", Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(8)
          .map(_.toString).mkString("\nCaused by: "), seconds)
    }
  }

  private def cancel(id: String): Unit = {
    tasks.get(id).cancel(true)
    root.sparkContext.cancelJobGroup(id)
    finish(id, "error", "cancelled", 0)
  }

  private def reply(): Unit = done.synchronized {
    val text = "[" + String.join(",", done.values) + "]"
    println("__IVM_DS__" + java.util.Base64.getEncoder.encodeToString(text.getBytes("UTF-8")) + "__")
  }

  def dispatch(encoded: String, waitMs: Long): Unit = {
    val message = json.readTree(java.util.Base64.getDecoder.decode(encoded))
    message.get("ack").forEach((id: JsonNode) => done.synchronized { done.remove(id.asText); () })
    message.get("submit").forEach { (item: JsonNode) =>
      val id = item.get(0).asText
      val task: Runnable = () => execute(id, item.get(1).asText, item.get(2).asText)
      if (!tasks.containsKey(id)) tasks.put(id, pool.submit(task))
      ()
    }
    message.get("cancel").forEach((id: JsonNode) => cancel(id.asText))
    done.synchronized { if (done.isEmpty) done.wait(waitMs) }
    reply()
  }

  def shutdown(): Unit = {
    tasks.forEach((id: String, task: Future[_]) => if (!task.isDone) cancel(id))
    pool.shutdownNow()
    sessions.clear()
    reply()
  }
}'''


@dataclass
class Request:
    id: str
    worker: str
    sql: str
    deadline: float
    cancelled: bool = False
    future: Future = field(default_factory=Future)


class Worker:
    """One SQL session, shaped like the Livy adapter's connection and cursor."""
    description = True

    def __init__(self, driver, name):
        self.driver, self.name = driver, name
        self.rows, self.seconds = [], None

    def cursor(self):
        return self

    def execute(self, sql):
        self.rows, self.seconds = self.driver.execute(self.name, sql)

    def fetchall(self):
        return self.rows

    def close(self):
        # The driver program ends every session at once.
        pass


class DriverSessions:
    def __init__(self, livy, threads, timeout_s):
        """``livy`` is the adapter's open connection, which keeps owning the session."""
        self.livy, self.timeout_s = livy, timeout_s
        self.url = f'{livy.get_connect_url()}/sessions/{livy.get_session_id()}/statements'
        self.http = requests.Session()
        self.token = 'ivm-ds-' + uuid4().hex[:12]
        self.name = self.token.replace('-', '_')
        self.changed = threading.Condition()
        self.count, self.waiting, self.outgoing, self.received = 0, {}, [], []
        self.closing, self.failure = False, None
        self._call(PROGRAM.replace('__NAME__', self.name).replace('__THREADS__', str(threads))
                   + '\n' + self._dispatch([], [], [], 1))
        self.thread = threading.Thread(target=self._run, name='livy-driver-sessions', daemon=True)
        self.thread.start()

    def worker(self):
        with self.changed:
            self.count += 1
            return Worker(self, f'{self.token}-worker-{self.count}')

    def execute(self, worker, sql):
        """Run ``sql`` on ``worker``'s session; return its rows and seconds in Spark."""
        with self.changed:
            if self.failure or self.closing:
                raise RuntimeError(f'Spark driver sessions are closed: {self.failure}')
            self.count += 1
            request = Request(f'{self.token}-{self.count}', worker, sql, time.monotonic() + self.timeout_s)
            self.waiting[request.id] = request
            self.outgoing.append(request)
            self.changed.notify_all()
        result = request.future.result()
        if 'error' not in result:
            return result['rows'], result['seconds']
        if request.cancelled:
            raise TimeoutError(f'Statement cancelled after its {self.timeout_s}s timeout')
        raise RuntimeError('Error while executing query: ' + result['error'])

    def close(self):
        with self.changed:
            self.closing = True
            self.changed.notify_all()
        self.thread.join()
        try:
            self._call(self.name + '.shutdown()', outage_s=60)
        except Exception:
            # Never replaces the outcome of the batch.
            logging.exception('Could not stop the Spark driver sessions')

    def _run(self):
        try:
            while True:
                with self.changed:
                    while not self.waiting and not self.closing:
                        self.changed.wait()
                    if not self.waiting:
                        return
                    expired = [r for r in self.waiting.values() if not r.cancelled and time.monotonic() > r.deadline]
                    for request in expired:
                        request.cancelled = True
                    code = self._dispatch(self.outgoing, expired, self.received, WAIT_MS)
                    self.outgoing, self.received = [], []
                results = self._call(code)
                with self.changed:
                    for result in results:
                        self.received.append(result['id'])
                        request = self.waiting.pop(result['id'], None)
                        if request:
                            request.future.set_result(result)
                if results:
                    time.sleep(QUEUE_PAUSE_S)
        except Exception as error:
            logging.exception('Lost the Spark driver sessions')
            with self.changed:
                self.failure = error
                for request in self.waiting.values():
                    request.future.set_result({'error': f'outcome unknown, lost the Spark driver sessions: {error}'})
                self.waiting.clear()

    def _dispatch(self, submit, cancel, ack, wait_ms):
        message = {'submit': [[r.id, r.worker, r.sql] for r in submit], 'cancel': [r.id for r in cancel], 'ack': ack}
        text = base64.b64encode(json.dumps(message).encode()).decode()
        chunks = ', '.join(f'"{text[i:i+LITERAL_CHUNK]}"' for i in range(0, len(text), LITERAL_CHUNK))
        return f'{self.name}.dispatch(Seq({chunks}).mkString, {wait_ms}L)'

    def _call(self, code, outage_s=OUTAGE_S):
        """Run one repeatable control statement and return the results it printed."""
        deadline = time.monotonic() + outage_s
        while True:
            statement = self._request('POST', self.url, deadline, json={'code': code, 'kind': 'spark'})
            url, interval = f'{self.url}/{statement["id"]}', 0.3
            while (body := self._request('GET', url, deadline)) is not None:
                state, output = body.get('state'), body.get('output') or {}
                if state in ('error', 'cancelled', 'cancelling') or output.get('status') == 'error':
                    raise RuntimeError(f'Spark driver sessions statement {state}: {output.get("ename")}: '
                                       f'{output.get("evalue")} {"".join(output.get("traceback") or [])[:2000]}')
                # A completed state can precede its output.
                if state == 'available' and output:
                    text = str((output.get('data') or {}).get('text/plain'))
                    found = REPLY.search(text)
                    if not found:
                        raise RuntimeError('Spark driver sessions returned no reply: ' + text[-2000:])
                    return json.loads(base64.b64decode(found[1]))
                time.sleep(interval)
                interval = min(interval * 1.5, 1.0)
            logging.warning('Livy lost a control statement; sending it again')

    def _request(self, method, url, deadline, **options):
        """JSON of one HTTP call, or None when Livy does not know the statement."""
        from dbt.adapters.fabricspark.livysession import _parse_retry_after
        attempt = 0
        while True:
            pause = min(0.5 * 2 ** attempt, 30)
            attempt += 1
            if time.monotonic() > deadline:
                raise TimeoutError('Livy did not finish a control statement in time')
            try:
                # The adapter refreshes an expiring token here.
                response = self.http.request(method, url, headers=self.livy.get_headers(), timeout=60, **options)
                if response.status_code < 400:
                    return response.json()
                problem = f'HTTP {response.status_code}: {response.text[:500]}'
                missing = method == 'GET' and response.status_code == 404
                if missing and attempt >= MISSING_POLLS:
                    return None
                if not missing and response.status_code != 429 and response.status_code < 500:
                    raise RuntimeError('Livy rejected a control statement: ' + problem)
                pause = max(pause, min(_parse_retry_after(response), 60))
            except requests.RequestException as error:
                problem = f'{type(error).__name__}: {error}'
            if time.monotonic() + pause > deadline:
                raise TimeoutError('Livy stayed unreachable: ' + problem)
            time.sleep(pause)
