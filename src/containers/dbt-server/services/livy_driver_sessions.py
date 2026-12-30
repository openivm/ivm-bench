"""Concurrent SQL sessions inside the Spark application of one Livy session.

Livy runs the statements of a session one at a time, and a second Livy session
would be a second Spark application, which OpenIVM refuses as a writer. Local
Livy is patched to run model SQL on several threads; Fabric's cannot be. Here a
small Scala program in the driver owns the threads and one ``spark.newSession()``
per worker. One Python thread sends new SQL to it and collects finished results
in short Livy statements.

The program is compiled once and registers a temporary SQL function. Control
statements call that function in SQL: every further Scala statement would add
a line to the interpreter, whose compiler fails after a few hundred of them.

Livy can lose a statement or its result. The program runs an identifier once and
keeps a result until it is acknowledged, so a control statement can always be
sent again without running any SQL twice.
"""
import base64
import json
import logging
import threading
import time
from concurrent.futures import Future
from dataclasses import dataclass, field
from uuid import uuid4

import requests

# Seconds between HTTP calls, at most 200 a minute.
CALL_INTERVAL_S = 0.3
# Workers queue their next SQL just after they receive a result.
QUEUE_PAUSE_S = 0.1
# Time one control statement waits in the driver for a result. SQL queued
# meanwhile goes out with the next one. Only an idle worker can queue SQL, and
# does so shortly after a result: the wait is long while all are busy and grows
# otherwise. A result that finishes between two statements is noticed late, and
# each takes one of the about 1000 SQL executions that Spark's history keeps.
MIN_WAIT_MS, MAX_WAIT_MS = 250, 4000
OUTAGE_S = 600
# Polls that may miss a statement before it is sent again.
MISSING_POLLS = 6

# Scala 2.12 and 2.13. Livy feeds a statement to the interpreter line by line,
# so only the last line of the object may complete it.
PROGRAM = r'''object __NAME__ {
  import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
  import java.util.concurrent.{ConcurrentHashMap, Executors, Future, ThreadFactory, ThreadPoolExecutor}
  import org.apache.spark.sql.SparkSession
  import org.apache.spark.sql.api.java.UDF2
  import org.apache.spark.sql.types.StringType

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

  private def dispatch(encoded: String, waitMs: Long): String = {
    val message = json.readTree(java.util.Base64.getDecoder.decode(encoded))
    message.get("ack").forEach((id: JsonNode) => done.synchronized { done.remove(id.asText); () })
    message.get("submit").forEach { (item: JsonNode) =>
      val id = item.get(0).asText
      val task: Runnable = () => execute(id, item.get(1).asText, item.get(2).asText)
      if (!tasks.containsKey(id)) tasks.put(id, pool.submit(task))
      ()
    }
    message.get("cancel").forEach((id: JsonNode) => cancel(id.asText))
    if (message.get("stop").asBoolean) {
      tasks.forEach((id: String, task: Future[_]) => if (!task.isDone) cancel(id))
      pool.shutdownNow()
      sessions.clear()
    }
    done.synchronized {
      if (done.isEmpty) done.wait(waitMs)
      "[" + String.join(",", done.values) + "]"
    }
  }

  // Over a literal one-row table, Spark's optimizer evaluates a deterministic
  // function on the driver (ConvertToLocalRelation). Without that table it
  // would run as a job on an executor.
  def start(): Unit = {
    // Threads inherit the class loader and Spark properties of this statement.
    pool.asInstanceOf[ThreadPoolExecutor].prestartAllCoreThreads()
    root.udf.register("__NAME__", new UDF2[String, java.lang.Long, String] {
      override def call(encoded: String, waitMs: java.lang.Long): String = {
        require(org.apache.spark.TaskContext.get() == null, "control statement left the driver")
        dispatch(encoded, waitMs)
      }
    }, StringType)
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
        self.livy, self.threads, self.timeout_s = livy, threads, timeout_s
        self.url = f'{livy.get_connect_url()}/sessions/{livy.get_session_id()}/statements'
        self.http = requests.Session()
        self.token = 'ivm-ds-' + uuid4().hex[:12]
        self.name = self.token.replace('-', '_')
        self.changed = threading.Condition()
        self.count, self.waiting, self.outgoing, self.received = 0, {}, [], []
        self.closing, self.failure = False, None
        self.next_call = 0.0
        self._statement('spark', PROGRAM.replace('__NAME__', self.name).replace('__THREADS__', str(threads))
                        + f'\n{self.name}.start()')
        # Fails here, before any model runs, if SQL cannot see the function.
        self._dispatch([], [], [], 1)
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
        raise RuntimeError('Error while executing query: ' + result['error'][:2000])

    def close(self):
        with self.changed:
            self.closing = True
            self.changed.notify_all()
        self.thread.join()
        try:
            self._dispatch([], [], [], 1, stop=True, outage_s=60)
        except Exception:
            # Never replaces the outcome of the batch.
            logging.exception('Could not stop the Spark driver sessions')

    def _run(self):
        wait_ms = MIN_WAIT_MS
        try:
            while True:
                self._pace()
                with self.changed:
                    while not self.waiting and not self.closing:
                        self.changed.wait()
                    if not self.waiting:
                        return
                    expired = [r for r in self.waiting.values() if not r.cancelled and time.monotonic() > r.deadline]
                    for request in expired:
                        request.cancelled = True
                    outgoing, received = self.outgoing, self.received
                    self.outgoing, self.received = [], []
                    if len(self.waiting) >= self.threads:
                        wait_ms = MAX_WAIT_MS
                    elif outgoing:
                        wait_ms = MIN_WAIT_MS
                results = self._dispatch(outgoing, expired, received, wait_ms)
                wait_ms = MIN_WAIT_MS if results else min(wait_ms * 4, MAX_WAIT_MS)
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

    def _dispatch(self, submit, cancel, ack, wait_ms, stop=False, outage_s=OUTAGE_S):
        """Exchange one message with the driver program; return its unacknowledged results."""
        message = {'submit': [[r.id, r.worker, r.sql] for r in submit], 'cancel': [r.id for r in cancel],
                   'ack': ack, 'stop': stop}
        text = base64.b64encode(json.dumps(message).encode()).decode()
        data = self._statement('sql', f"SELECT {self.name}('{text}', {wait_ms}L) AS reply FROM VALUES (1)", outage_s)
        return json.loads(data['application/json']['data'][0][0])

    def _statement(self, kind, code, outage_s=OUTAGE_S):
        """Run one repeatable control statement and return its output data."""
        deadline = time.monotonic() + outage_s
        failed = False
        while True:
            statement = self._request('POST', self.url, deadline, json={'code': code, 'kind': kind})
            url, problem = f'{self.url}/{statement["id"]}', 'lost by Livy'
            while (body := self._request('GET', url, deadline)) is not None:
                state, output = body.get('state'), body.get('output') or {}
                if state in ('error', 'cancelled', 'cancelling') or output.get('status') == 'error':
                    problem = ' '.join(f'{output.get("ename")}: {output.get("evalue")}'.split())
                    if failed:
                        raise RuntimeError('Spark driver control statement failed twice: ' + problem[:300])
                    failed = True
                    break
                # A completed state can precede its output.
                if state == 'available' and output:
                    return output.get('data') or {}
            logging.warning('Sending a Spark driver control statement again: %s', problem[:2000])

    def _pace(self):
        time.sleep(max(0.0, self.next_call - time.monotonic()))

    def _request(self, method, url, deadline, **options):
        """JSON of one HTTP call, or None when Livy does not know the statement."""
        from dbt.adapters.fabricspark.livysession import _parse_retry_after
        attempt = 0
        while True:
            pause = min(0.5 * 2 ** attempt, 30)
            attempt += 1
            if time.monotonic() > deadline:
                raise TimeoutError('Livy did not finish a control statement in time')
            self._pace()
            self.next_call = time.monotonic() + CALL_INTERVAL_S
            try:
                # The adapter refreshes an expiring token here.
                response = self.http.request(method, url, headers=self.livy.get_headers(), timeout=60, **options)
                if response.status_code < 400:
                    return response.json()
                problem = f'HTTP {response.status_code}: {response.text[:300]}'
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
