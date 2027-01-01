"""Concurrent SQL sessions inside the Spark application of one Livy session.

Livy runs the statements of a session one at a time, and a second Livy session
would be a second Spark application, which OpenIVM refuses as a writer. Local
Livy is patched to run model SQL on several threads; Fabric's cannot be. Here a
small Scala program in the driver owns the threads and one ``spark.newSession()``
per worker. One Python thread sends new SQL to it and collects finished results
in short Livy statements.

The program is compiled once per Livy session and registers a temporary SQL
function, which control statements call. Compiling Scala is the fragile part on
Fabric: every statement adds a line to the interpreter, whose compiler fails
after a few hundred of them and sometimes on a second copy of the program.
Later batches therefore find the function and start with their own threads,
sessions and results.

Livy can lose a statement or its result. The program runs an identifier once and
keeps a result until it is acknowledged, so a control statement can always be
sent again without running any SQL twice.
"""
import base64
import hashlib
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
# Between two looks at where the statements' threads are.
SAMPLE_MS = 100
# Polls that may miss a statement before it is sent again.
MISSING_POLLS = 6

# Bench only: what sizes a key filter gets on this runtime, by how its query is run.
DIAGNOSED = False
DIAGNOSIS = r"""object __OBJECT__ {
  import org.apache.spark.sql.{Column, DataFrame, SparkSession}
  import org.apache.spark.sql.catalyst.expressions.{BloomFilterMightContain, Literal, ScalarSubquery, XxHash64}
  import org.apache.spark.sql.catalyst.expressions.aggregate.BloomFilterAggregate
  import org.apache.spark.sql.execution.SQLExecution

  private val out = new StringBuilder
  private val prefix = "spark.sql.optimizer.runtime.bloomFilter."
  private val keys = Array(prefix + "maxNumItems", prefix + "maxNumBits", prefix + "expectedNumItems", prefix + "numBits",
    prefix + "enabled", prefix + "applicationSideScanSizeThreshold", prefix + "creationSideThreshold",
    "spark.sql.adaptive.enabled", "spark.sql.shuffle.partitions", "spark.native.enabled")

  private def settings(label: String, session: SparkSession): Unit = {
    var i = 0
    while (i < keys.length) {
      out.append("DIAG conf " + label + " " + keys(i) + " session=" + session.conf.getOption(keys(i)) +
        " app=" + session.sparkContext.getConf.getOption(keys(i)) + "\n")
      i += 1
    }
    val all = session.conf.getAll.iterator
    while (all.hasNext) {
      val (key, value) = all.next()
      if (key.toLowerCase.contains("bloom")) out.append("DIAG conf " + label + " set " + key + "=" + value + "\n")
    }
  }

  private def deepest(error: Throwable): String = {
    var at = error
    while (at.getCause != null && at.getCause != at) at = at.getCause
    (at.getClass.getName + ": " + String.valueOf(at.getMessage)).replace("\n", " ").take(240)
  }

  private def filter(session: SparkSession, rows: Long, parts: Int, items: Long, bits: Long): DataFrame = {
    val frame = session.range(0L, rows, 1L, parts)
    val hash = new XxHash64(Seq(frame.col("id").expr))
    val built =
      if (bits < 0L) new BloomFilterAggregate(hash, Literal(items))
      else new BloomFilterAggregate(hash, Literal(items), Literal(bits))
    frame.agg(new Column(built.toAggregateExpression()))
  }

  private def attempt(label: String, session: SparkSession, rows: Long, parts: Int, items: Long, bits: Long, mode: String): Unit = {
    val started = System.nanoTime()
    val result = try {
      val built = filter(session, rows, parts, items, bits)
      if (mode == "collect") built.collect()(0).getAs[Array[Byte]](0).length + " bytes"
      else if (mode == "rdd") built.queryExecution.toRdd.collect()(0).getBinary(0).length + " bytes"
      else if (mode == "execution") {
        val execution = built.queryExecution
        SQLExecution.withNewExecutionId(execution, Some("diag")) { execution.toRdd.collect()(0).getBinary(0).length + " bytes" }
      } else {
        val probe = session.range(0L, rows, 1L, parts)
        val kept = probe.where(new Column(BloomFilterMightContain(
          ScalarSubquery(built.queryExecution.logical), new XxHash64(Seq(probe.col("id").expr)))))
        if (mode == "subquery-collect") kept.count() + " rows"
        else if (mode == "subquery-rdd") kept.queryExecution.toRdd.count() + " rows"
        else {
          val execution = kept.queryExecution
          SQLExecution.withNewExecutionId(execution, Some("diag")) { execution.toRdd.count() + " rows" }
        }
      }
    } catch { case error: Throwable => "FAILED " + deepest(error) }
    out.append("DIAG " + label + " rows=" + rows + " parts=" + parts + " items=" + items + " bits=" + bits + " mode=" + mode +
      " -> " + result + " in " + (System.nanoTime() - started) / 1000000L + " ms\n")
  }

  private def copy(): SparkSession = {
    val created = spark.newSession()
    val all = spark.conf.getAll.iterator
    while (all.hasNext) {
      val (key, value) = all.next()
      if (created.conf.getOption(key) != Some(value)) try created.conf.set(key, value) catch { case _: Exception => }
    }
    created
  }

  private val modes = Array("collect", "rdd", "execution", "subquery-collect", "subquery-rdd", "subquery-execution")

  private def round(label: String, session: SparkSession): Unit = {
    settings(label, session)
    var i = 0
    while (i < modes.length) {
      attempt(label, session, 100000L, 200, 100000L, 800000L, modes(i))
      attempt(label, session, 20000000L, 200, 20000000L, -1L, modes(i))
      attempt(label, session, 20000000L, 200, 3000000L, 21897846L, modes(i))
      i += 1
    }
  }

  def run(): String = {
    out.append("DIAG version " + spark.version + "\n")
    round("root", spark)
    round("copy", copy())
    val low = copy()
    low.conf.set(prefix + "maxNumBits", "1048576")
    round("low-bits", low)
    val high = copy()
    high.conf.set(prefix + "maxNumBits", "536870912")
    high.conf.set(prefix + "maxNumItems", "40000000")
    round("high-caps", high)
    out.toString
  }
}"""

# Scala 2.12 and 2.13. Livy feeds a statement to the interpreter line by line,
# so only the last line of the object may complete it. No function literals: on
# Fabric their types are what a later compile in a session failed on.
PROGRAM = r'''object __OBJECT__ {
  import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
  import java.util.concurrent.{Callable, ConcurrentHashMap, Executors, Future, LinkedBlockingQueue, ThreadFactory, ThreadPoolExecutor, TimeUnit}
  import org.apache.spark.sql.{Row, SparkSession}
  import org.apache.spark.sql.api.java.UDF2
  import org.apache.spark.sql.types.{StringType, StructType}

  private val root: SparkSession = spark
  private val json = new ObjectMapper()
  private val daemons = new ThreadFactory {
    override def newThread(task: Runnable): Thread = {
      val thread = new Thread(task, "ivm-ds-model")
      thread.setDaemon(true)
      thread
    }
  }
  // Threads inherit the class loader and Spark properties of their creator. This
  // one is the child of the Scala statement and creates every batch's threads; a
  // control statement would pass on its own SQL execution.
  private val launcher = Executors.newSingleThreadExecutor(daemons)
  private val batches = new java.util.HashSet[String]()
  private var batch: Batch = null

  // newSession() drops what was SET on the Livy session, and its current catalog
  // and database. Settings that Spark refuses to change at run time are the
  // application's and already shared.
  private def open(): SparkSession = {
    val created = root.newSession()
    try {
      created.catalog.setCurrentCatalog(root.catalog.currentCatalog())
      created.catalog.setCurrentDatabase(root.catalog.currentDatabase)
    } catch { case _: Exception => }
    val settings = root.conf.getAll.iterator
    while (settings.hasNext) {
      val (key, value) = settings.next()
      if (created.conf.getOption(key) != Some(value))
        try created.conf.set(key, value) catch { case _: Exception => }
    }
    created
  }

  // JSON values as Livy's SQL interpreter returns them; other types as text.
  private def cells(rows: Array[Row]): Array[Array[Any]] = {
    val result = new Array[Array[Any]](rows.length)
    var r = 0
    while (r < rows.length) {
      result(r) = new Array[Any](rows(r).length)
      var c = 0
      while (c < rows(r).length) {
        result(r)(c) = rows(r).get(c) match {
          case value @ (null | _: String | _: Boolean | _: java.lang.Number) => value
          case other => other.toString
        }
        c += 1
      }
      r += 1
    }
    result
  }

  // Name, type and nullability of each result column, as Livy's SQL interpreter gives them.
  private def columns(schema: StructType): Array[Array[Any]] = {
    val result = new Array[Array[Any]](schema.length)
    var c = 0
    while (c < schema.length) {
      result(c) = Array[Any](schema(c).name, schema(c).dataType.typeName, schema(c).nullable)
      c += 1
    }
    result
  }

  private def describe(error: Throwable): String = {
    var text = error.toString
    var cause = error.getCause
    while (cause != null && text.length < 4000) {
      text += "\nCaused by: " + cause
      cause = cause.getCause
    }
    text
  }

  // Where the deepest cause was thrown: the message of a bare require names nothing. The frames nearest the
  // throw, then the OpenIVM ones that led there.
  private def trace(error: Throwable): String = {
    var root = error
    while (root.getCause != null && root.getCause != root) root = root.getCause
    val frames = root.getStackTrace
    val text = new java.lang.StringBuilder(root.toString)
    var f = 0
    var kept = 0
    while (f < frames.length && kept < 60) {
      if (f < 20 || frames(f).getClassName.startsWith("org.openivm")) {
        text.append("\n  at ").append(frames(f).toString)
        kept += 1
      }
      f += 1
    }
    // A task's failure is thrown on an executor, so its frames name no engine code. The exceptions that wrap it
    // were thrown on the driver: their OpenIVM frames are the path that started the job.
    var outer = error
    while (outer != null && outer != root && kept < 120) {
      val seen = outer.getStackTrace
      var o = 0
      var named = false
      while (o < seen.length && kept < 120) {
        if (seen(o).getClassName.startsWith("org.openivm")) {
          if (!named) { text.append("\n  wrapped by ").append(outer.getClass.getName); named = true }
          text.append("\n  at ").append(seen(o).toString)
          kept += 1
        }
        o += 1
      }
      outer = if (outer.getCause == outer) null else outer.getCause
    }
    text.toString
  }

  // Where a statement's thread is: its state or "job" while Spark runs one for it, the remote service it is
  // calling if any, the package of its innermost frame outside the JDK and Scala, and its innermost OpenIVM frame.
  private def place(thread: Thread): String = {
    val frames = thread.getStackTrace
    var leaf: String = null
    var own: String = null
    var service: String = null
    var job = false
    var f = 0
    while (f < frames.length) {
      val name = frames(f).getClassName
      val method = frames(f).getMethodName
      if (leaf == null && !name.startsWith("java.") && !name.startsWith("jdk.") && !name.startsWith("sun.") && !name.startsWith("scala.")) {
        var dots = 0
        var end = 0
        while (end < name.length && dots < 5) { if (name.charAt(end) == '.') dots += 1; end += 1 }
        leaf = if (dots == 5) name.substring(0, end - 1) else name
      }
      if (own == null && name.startsWith("org.openivm")) own = name.substring(name.lastIndexOf('.') + 1) + "." + method
      if (service == null && name.toLowerCase.contains("metastore")) service = "metastore"
      if (service == null && (name.contains(".azurebfs.") || name.toLowerCase.contains("onelake"))) service = "storage"
      if (name == "org.apache.spark.scheduler.DAGScheduler" && method == "runJob") job = true
      f += 1
    }
    (if (job) "job" else thread.getState.toString) + " | " + service + " | " + leaf + " | " + own
  }

  private class Batch(val id: String, threads: Int, sampleMs: Int) {
    private val sessions = new ConcurrentHashMap[String, SparkSession]()
    private val tasks = new ConcurrentHashMap[String, Future[_]]()
    private val done = new java.util.LinkedHashMap[String, String]()
    private val pool = new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.SECONDS, new LinkedBlockingQueue[Runnable](), daemons)
    pool.prestartAllCoreThreads()
    // Spark's history shows what runs as a job; the rest of a statement's time is only visible on its thread.
    private val running = new ConcurrentHashMap[Thread, String]()
    private val samples = new java.util.HashMap[String, java.lang.Integer]()
    private val sampler = new Thread(new Runnable { override def run(): Unit = sample() }, "ivm-ds-sampler")
    sampler.setDaemon(true)
    if (sampleMs > 0) sampler.start()

    private def sample(): Unit = {
      try {
        while (!pool.isShutdown) {
          Thread.sleep(sampleMs.toLong)
          val threads = running.keySet.iterator
          while (threads.hasNext) {
            val at = place(threads.next())
            samples.synchronized {
              val key = if (samples.containsKey(at) || samples.size < 2000) at else "other"
              val seen = samples.get(key)
              samples.put(key, java.lang.Integer.valueOf(if (seen == null) 1 else seen.intValue + 1))
            }
          }
        }
      } catch { case _: InterruptedException => }
    }

    def sampled(): String = samples.synchronized {
      val reply = new java.util.LinkedHashMap[String, Any]()
      reply.put("interval_ms", sampleMs)
      reply.put("samples", new java.util.HashMap[String, java.lang.Integer](samples))
      json.writeValueAsString(reply)
    }

    private def finish(task: String, key: String, value: Any, started: Long, columns: Any = null, trace: String = null): Unit = {
      val result = new java.util.LinkedHashMap[String, Any]()
      result.put("id", task)
      result.put(key, value)
      if (columns != null) result.put("columns", columns)
      if (trace != null) result.put("trace", trace)
      result.put("seconds", (System.nanoTime() - started) / 1e9)
      val text = json.writeValueAsString(result)
      done.synchronized { done.putIfAbsent(task, text); done.notifyAll() }
    }

    private def execute(task: String, worker: String, sql: String): Unit = {
      val started = System.nanoTime()
      running.put(Thread.currentThread, task)
      try {
        root.sparkContext.setJobGroup(task, sql.substring(0, Math.min(sql.length, 200)), true)
        // Without an allocation file, each pool gets a fair share of the cores.
        root.sparkContext.setLocalProperty("spark.scheduler.pool", worker)
        if (!sessions.containsKey(worker)) sessions.put(worker, open())
        val frame = sessions.get(worker).sql(sql)
        finish(task, "rows", cells(frame.collect()), started, columns(frame.schema))
      } catch { case error: Throwable => finish(task, "error", describe(error), started, null, trace(error)) }
      finally running.remove(Thread.currentThread)
    }

    def submit(task: String, worker: String, sql: String): Unit =
      if (!tasks.containsKey(task)) tasks.put(task, pool.submit(new Runnable { override def run(): Unit = execute(task, worker, sql) }))

    def cancel(task: String): Unit = {
      tasks.get(task).cancel(true)
      root.sparkContext.cancelJobGroup(task)
      finish(task, "error", "cancelled", System.nanoTime())
    }

    def acknowledge(task: String): Unit = done.synchronized { done.remove(task) }

    def stop(): Unit = {
      val all = tasks.keySet.iterator
      while (all.hasNext) {
        val task = all.next()
        if (!tasks.get(task).isDone) cancel(task)
      }
      pool.shutdownNow()
      sessions.clear()
    }

    def results(waitMs: Long): String = done.synchronized {
      if (done.isEmpty) done.wait(waitMs)
      "[" + String.join(",", done.values) + "]"
    }
  }

  private def dispatch(encoded: String, waitMs: Long): String = {
    val message = json.readTree(java.util.Base64.getDecoder.decode(encoded))
    val id = message.get("batch").asText
    // A batch starts with its first message and ends the one before it. Results
    // that arrive later stay with that one; its repeated messages fail here.
    if (batches.add(id)) {
      if (batch != null) batch.stop()
      val sampleMs = if (message.has("sample_ms")) message.get("sample_ms").asInt else 0
      batch = launcher.submit(new Callable[Batch] { override def call(): Batch = new Batch(id, message.get("threads").asInt, sampleMs) }).get()
    }
    require(batch.id == id, "a later batch replaced this one")
    if (message.has("sampled")) return batch.sampled()
    val ack = message.get("ack").elements
    while (ack.hasNext) batch.acknowledge(ack.next().asText)
    val submit = message.get("submit").elements
    while (submit.hasNext) {
      val item: JsonNode = submit.next()
      batch.submit(item.get(0).asText, item.get(1).asText, item.get(2).asText)
    }
    val cancel = message.get("cancel").elements
    while (cancel.hasNext) batch.cancel(cancel.next().asText)
    if (message.get("stop").asBoolean) batch.stop()
    batch.results(waitMs)
  }

  // Over a literal one-row table, Spark's optimizer evaluates a deterministic
  // function on the driver (ConvertToLocalRelation). Without that table it
  // would run as a job on an executor.
  def register(name: String): Unit = {
    launcher.submit(new Runnable { override def run(): Unit = () }).get()
    root.udf.register(name, new UDF2[String, java.lang.Long, String] {
      override def call(encoded: String, waitMs: java.lang.Long): String = {
        require(org.apache.spark.TaskContext.get() == null, "control statement left the driver")
        if (encoded.isEmpty) "[]" else dispatch(encoded, waitMs)
      }
    }, StringType)
  }
}'''
# A changed program never meets the function of an older one.
FUNCTION = 'ivm_ds_driver_' + hashlib.sha256(PROGRAM.encode()).hexdigest()[:12]


def _call(message, wait_ms):
    # sql-catalog: exempt calls the driver program's own function, not workload SQL.
    return f"SELECT {FUNCTION}('{message}', {wait_ms}L) AS reply FROM VALUES (1)"


class StatementFailed(RuntimeError):
    """Livy ran a control statement and it failed."""


class OutcomeUnknown(RuntimeError):
    """SQL that did not run, or may have run: sending it again is the caller's risk."""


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
        # Each column is its name, type and whether it can hold NULL.
        self.rows, self.seconds, self.columns = [], None, []

    def cursor(self):
        return self

    def execute(self, sql):
        self.rows, self.seconds, self.columns = self.driver.execute(self.name, sql)

    def fetchall(self):
        return self.rows

    def close(self):
        # The driver program ends every session at once.
        pass


class DriverSessions:
    def __init__(self, livy, timeout_s, samples_path=None):
        """``livy`` is the adapter's open connection, which keeps owning the session.

        With ``samples_path``, the driver samples where its statements' threads
        are and ``close`` writes the counts there.
        """
        self.livy, self.timeout_s, self.samples_path = livy, timeout_s, samples_path
        self.url = f'{livy.get_connect_url()}/sessions/{livy.get_session_id()}/statements'
        self.http = requests.Session()
        self.next_call = 0.0
        self.changed = threading.Condition()
        self.count, self.waiting, self.outgoing, self.received = 0, {}, [], []
        self.closing, self.failure, self.thread = False, None, None
        self._install()
        self._diagnose()

    def _diagnose(self):
        """Bench only: log the key filter sizes this runtime produces, once a process."""
        global DIAGNOSED
        if DIAGNOSED or not self.url.startswith('https://'):
            return
        DIAGNOSED = True
        name = 'ivm_diag_' + uuid4().hex[:12]
        try:
            data = self._statement('spark', DIAGNOSIS.replace('__OBJECT__', name) + f'\nprint({name}.run())', outage_s=1800, attempts=1)
            text = str(data.get('text/plain', data))
            for line in text.splitlines():
                logging.info('Key filter diagnosis: %s', line[:600])
        except Exception:
            logging.exception('Key filter diagnosis failed')
            raise
        # A failed run keeps this log; a successful one does not.
        raise RuntimeError('Key filter diagnosis done: ' + text[:30000])

    def _install(self):
        """Compile the program unless this Livy session has it, whoever put it there."""
        probe = _call('', 1)
        try:
            self._statement('sql', probe, attempts=1)
            return
        except StatementFailed as error:
            logging.info('Compiling the Spark driver program: %s', error)
        for last in (False, True):
            # A name that failed to compile stays broken in the interpreter.
            name = 'ivm_ds_' + uuid4().hex[:12]
            try:
                self._statement('spark', PROGRAM.replace('__OBJECT__', name) + f'\n{name}.register("{FUNCTION}")', attempts=1)
                break
            except StatementFailed:
                if last:
                    raise
                logging.exception('Compiling the Spark driver program again under another name')
        # Fails here, before any model runs, if SQL cannot see the function.
        self._statement('sql', probe)

    def start(self, threads):
        """Begin a batch with ``threads`` new driver threads, replacing the one before."""
        self.threads, self.token = threads, 'ivm-ds-' + uuid4().hex[:12]
        self._dispatch([], [], [], 1)
        self.thread = threading.Thread(target=self._run, name='livy-driver-sessions', daemon=True)
        self.thread.start()

    def worker(self):
        with self.changed:
            self.count += 1
            return Worker(self, f'{self.token}-worker-{self.count}')

    def execute(self, worker, sql):
        """Run ``sql`` on ``worker``'s session; return its rows, seconds in Spark and columns."""
        with self.changed:
            if self.failure or self.closing:
                raise OutcomeUnknown(f'Spark driver sessions are closed: {self.failure}')
            self.count += 1
            request = Request(f'{self.token}-{self.count}', worker, sql, time.monotonic() + self.timeout_s)
            self.waiting[request.id] = request
            self.outgoing.append(request)
            self.changed.notify_all()
        result = request.future.result()
        if 'error' not in result:
            return result['rows'], result['seconds'], result.get('columns', [])
        if result.get('trace'):
            logging.error('Spark failed a statement on %s: %s', worker, result['trace'])
        if request.cancelled:
            raise TimeoutError(f'Statement cancelled after its {self.timeout_s}s timeout')
        if result.get('lost'):
            raise OutcomeUnknown(result['error'])
        raise RuntimeError('Error while executing query: ' + result['error'][:2000])

    def close(self):
        with self.changed:
            self.closing = True
            self.changed.notify_all()
        if self.thread is None:
            return
        self.thread.join()
        try:
            if self.samples_path:
                with open(self.samples_path, 'w') as out:
                    json.dump(self._dispatch([], [], [], 1, outage_s=60, sampled=True), out)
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
                    request.future.set_result(
                        {'lost': True, 'error': f'outcome unknown, lost the Spark driver sessions: {error}'})
                self.waiting.clear()

    def _dispatch(self, submit, cancel, ack, wait_ms, stop=False, outage_s=OUTAGE_S, sampled=False):
        """Exchange one message with the driver program; return its unacknowledged results, or its samples."""
        message = {'batch': self.token, 'threads': self.threads,
                   'submit': [[r.id, r.worker, r.sql] for r in submit],
                   'cancel': [r.id for r in cancel], 'ack': ack, 'stop': stop}
        if self.samples_path:
            message['sample_ms'] = SAMPLE_MS
        if sampled:
            message['sampled'] = True
        text = base64.b64encode(json.dumps(message).encode()).decode()
        data = self._statement('sql', _call(text, wait_ms), outage_s)
        return json.loads(data['application/json']['data'][0][0])

    def _statement(self, kind, code, outage_s=OUTAGE_S, attempts=2):
        """Run one repeatable control statement and return its output data."""
        deadline = time.monotonic() + outage_s
        while True:
            statement = self._request('POST', self.url, deadline, json={'code': code, 'kind': kind})
            url, problem = f'{self.url}/{statement["id"]}', 'lost by Livy'
            while (body := self._request('GET', url, deadline)) is not None:
                state, output = body.get('state'), body.get('output') or {}
                if state in ('error', 'cancelled', 'cancelling') or output.get('status') == 'error':
                    problem = ' '.join(f'{output.get("ename")}: {output.get("evalue")}'.split())
                    attempts -= 1
                    if not attempts:
                        raise StatementFailed('Spark driver control statement failed: ' + problem[:300])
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
