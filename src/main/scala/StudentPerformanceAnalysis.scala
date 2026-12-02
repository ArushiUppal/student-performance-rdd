import org.apache.spark.{SparkConf, SparkContext}
import scala.io.{Source, StdIn}
import scala.util.Using

// Task 1: entity class
case class Student(studentId: Int, name: String, department: String, semester: Int, marks: Double)

object StudentPerformanceAnalysis {

  def header(title: String): Unit = println(s"\n========== $title ==========")

  def show(s: Student): Unit =
    println(f"${s.studentId}%-6d ${s.name}%-20s ${s.department}%-6s Sem ${s.semester}%-3d ${s.marks}%6.1f")

  def loadStudents(path: String): List[Student] =
    Using.resource(Source.fromFile(path)) { src =>
      src.getLines().drop(1).filter(_.trim.nonEmpty).map { line =>
        val f = line.split(",").map(_.trim)
        Student(f(0).toInt, f(1), f(2), f(3).toInt, f(4).toDouble)
      }.toList
    }

  def main(args: Array[String]): Unit = {
    // local[4] = run on this machine with 4 worker threads.
    // setIfMissing lets spark-submit --master override it on a real cluster.
    val conf = new SparkConf()
      .setAppName("StudentPerformanceAnalysis")
      .setIfMissing("spark.master", "local[4]")
    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    // Task 2: build Student objects, then convert the collection into an RDD
    val students: List[Student] = loadStudents("data/students.csv")
    val studentRDD = sc.parallelize(students, 4).setName("studentRDD")

    // Task 3: RDD operations
    header("All student records")
    // collect() first so that output prints on the driver, in order
    studentRDD.collect().foreach(show)

    header("Students who scored more than 75")
    val above75 = studentRDD.filter(_.marks > 75).setName("above75")
    above75.collect().foreach(show)
    println(s"Count: ${above75.count()}")

    header("Number of students in each department")
    val deptCounts = studentRDD.map(s => (s.department, 1)).reduceByKey(_ + _).sortByKey()
    deptCounts.collect().foreach { case (d, n) => println(f"$d%-6s $n%3d") }

    header("Average marks")
    val average = studentRDD.map(_.marks).mean()
    println(f"Average marks of all students: $average%.2f")

    header("Student with the highest marks")
    // if two students tie, the one with the smaller ID is returned
    val topper = studentRDD.reduce { (a, b) =>
      if (a.marks > b.marks || (a.marks == b.marks && a.studentId < b.studentId)) a else b
    }
    show(topper)

    // Task 4: transformations vs actions
    header("Transformations vs actions")
    val names = studentRDD.map(_.name) // transformation: returns a new RDD
    println(s"map() returned an RDD, not data: ${names.getClass.getSimpleName}")
    println(s"take(3), an action, returned data: ${names.take(3).mkString(", ")}")
    println(s"count(), an action, returned a number: ${names.count()}")

    // Task 5: lazy evaluation. The accumulator counts how many records map() touches.
    // (Used for demonstration only: task retries can inflate accumulators in transformations.)
    header("Lazy evaluation")
    val processed = sc.longAccumulator("recordsProcessed")
    val step1 = studentRDD.map { s => processed.add(1); s }.setName("step1_map")
    val step2 = step1.filter(_.marks > 75).setName("step2_filter")
    val step3 = step2.map(s => (s.department, s.marks)).setName("step3_pairs")
    val step4 = step3.reduceByKey((a, b) => math.max(a, b)).setName("step4_deptMax")
    println(s"4 transformations defined. Records processed so far: ${processed.value}")

    sc.setJobDescription("Lazy evaluation: highest mark above 75 per department")
    val result = step4.collect().sortBy(_._1)
    println(s"After collect(). Records processed: ${processed.value}")
    result.foreach { case (d, m) => println(f"$d%-6s highest = $m%.1f") }

    // Task 6: lineage, which Spark turns into the DAG
    header("RDD lineage (DAG)")
    println(step4.toDebugString)

    // Task 7: show how records are split across partitions (one task per partition)
    header("Partitions")
    studentRDD
      .mapPartitionsWithIndex((i, it) => Iterator((i, it.map(_.studentId).toList)))
      .collect()
      .foreach { case (i, ids) => println(s"Partition $i -> ${ids.size} records: ${ids.mkString(", ")}") }
    println(s"Master: ${sc.master}, default parallelism: ${sc.defaultParallelism}")

    if (args.contains("--keep-ui")) {
      println(s"\nSpark UI: ${sc.uiWebUrl.getOrElse("not available")}  (press Enter to exit)")
      StdIn.readLine()
    }
    sc.stop()
  }
}
