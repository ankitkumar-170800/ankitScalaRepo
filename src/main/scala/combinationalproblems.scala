//import org.apache.commons.lang.StringUtils.right
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, column, concat, current_date, datediff, initcap, length, lit, month, months_between, substring, to_date, upper, when, year}
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}

import java.io.FileNotFoundException

object combinationalproblems {

  def main(args: Array[String]): Unit = {


    val spark = SparkSession.builder()
      .appName("spark-program")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._
//question 9
//val data = List(
//
//  ("karthik", "Data", 260, "2016-04-01", 8),
//
//  ("pratik", "QA", 240, "2021-01-10", 22),
//
//  ("veer", "Data", 200, "2023-02-15", 18),
//
//  ("veena", "HR", 250, "2019-07-20", 12)
//
//).toDF("name", "dept", "total_working_days", "join_date", "absent_days")
//
//    val data1 = data.select(
//      col("*"),
//      concat( col("dept") , lit("_") , upper( substring( col("name"), length(col("name")), 1 ) ) ).as("Attendance_Key")
//    )
//    substring( col("name"), length(col("name")) , 1 )
//      data1.show()
//
    //question 8

//    val data = List(
//
//      ("karthik", "Bangalore", 120000, "2015-08-10", 300),
//
//      ("pratik", "Pune", 85000, "2020-03-01", 180),
//
//      ("veer", "Delhi", 60000, "2022-06-15", 120),
//
//      ("veena", "Chennai", 100000, "2018-11-20", 200)
//
//    ).toDF("name", "location", "monthly_salary", "join_date", "monthly_output_units")
//
//    val data1 = data.select(
//      col("*"),
//      concat( initcap(col("name")) , lit("@"), upper(substring(col("location"),1,1))).as("Cost_Tag"),
//      (months_between(current_date(), to_date(col("join_date"), "yyyy-MM-dd"))/12).as("Years_in_Organization"),
//      ( (col("monthly_salary")*12 ) / (col("monthly_output_units")*12) ).as("Cost_Per_Unit"),
//      when( ( (col("monthly_salary")*12 ) / (col("monthly_output_units")*12) )  < 500 && (months_between(current_date(), to_date(col("join_date"), "yyyy-MM-dd"))/12) > 5, lit("HIGHLY_EFFIECIENT"))
//        .when( ( (col("monthly_salary")*12 ) / (col("monthly_output_units")*12) ) >= 500 && ( (col("monthly_salary")*12 ) / (col("monthly_output_units")*12) ) <= 1200, lit("MODERATE"))
//        .when( ( (col("monthly_salary")*12 ) / (col("monthly_output_units")*12) ) > 1200 , lit("INEFFICIENT"))
//        .otherwise(lit("REVIEW")).alias("Efficiency_Category")
//    )
//
//    data1.show()

//question7
//val data = List(
//
//  ("karthik", "Data", 140000, "2019-04-15", 4.8),
//
//  ("pratik", "QA", 90000, "2021-06-01", 3.1),
//
//  ("veer", "Data", 65000, "2023-01-10", 2.7),
//
//  ("veena", "HR", 115000, "2020-02-20", 4.0)
//
//).toDF("name", "dept", "current_salary", "last_hike_date", "skill_score")
//
//
//    val data1 = data.select(
//      col("*"),
//      concat(upper(substring(col("name"),1,2)) , lit("_"), col("dept") ).as("Promotion_Key"),
//      (months_between(current_date(),to_date(col("last_hike_date"), "yyyy-MM-dd"))/12).as("Years_Since_Last_Hike"),
//      ( col("current_salary")/(months_between(current_date(),to_date(col("last_hike_date"), "yyyy-MM-dd"))/12) ).alias("Salary_Momentum"),
//      when( (months_between(current_date(),to_date(col("last_hike_date"), "yyyy-MM-dd"))/12) > 3 && col("skill_score") >= 4.5, lit("READY"))
//        .when( (months_between(current_date(),to_date(col("last_hike_date"), "yyyy-MM-dd"))/12) >= 2 && (months_between(current_date(),to_date(col("last_hike_date"), "yyyy-MM-dd"))/12) <= 3 , lit("WATCHLIST"))
//        .when( (months_between(current_date(),to_date(col("last_hike_date"), "yyyy-MM-dd"))/12) < 2 && col("skill_score") < 3 , lit("NOT_READY"))
//        .otherwise(lit("NEUTRAL")).as("Promotion_Readiness")
//
//
//
//    )
//
//    data1.show()

    //questions6
//    val data = List(
//
//      ("karthik", "Data", 420, "2016-05-10", 2.5),
//
//      ("pratik", "QA", 300, "2021-01-15", 3.8),
//
//      ("veer", "Data", 180, "2023-03-01", 4.5),
//
//      ("veena", "HR", 260, "2019-07-20", 3.2)
//
//    ).toDF("name", "dept", "tasks_completed", "join_date", "avg_task_time_hours")
//
//    val data1 = data.select(
//      col("*"),
//      concat(initcap(col("name")) , lit("-") , length(col("dept"))).as("Productivity_id"),
//      months_between(current_date(), to_date(col("join_date"),"yyyy-MM-dd")).as("tenure_in_months"),
//      ( (col("tasks_completed")*30)/col("avg_task_time_hours") ).as("Productivity_Score"),
//      when( months_between(current_date(), to_date(col("join_date"),"yyyy-MM-dd")) < 12 && ( (col("tasks_completed")*30)/col("avg_task_time_hours") ) < 50, lit("LOW_PRODUCTIVITY"))
//        .when( ( (col("tasks_completed")*30)/col("avg_task_time_hours") ) >= 50 && ( (col("tasks_completed")*30)/col("avg_task_time_hours") ) <= 120, lit("MODERATE"))
//        .when( months_between(current_date(), to_date(col("join_date"),"yyyy-MM-dd")) >= 36 && ( (col("tasks_completed")*30)/col("avg_task_time_hours") ) > 120, lit("HIGH"))
//        .otherwise(lit("STABLE")).as("Productivity_Category")
//    )
//
//    data1.show()
//    //questions5
//    val data = List(
//
//      ("karthik", "Architect", 150000, "2014-06-01", 18),
//
//      ("pratik", "Engineer", 90000, "2019-09-10", 12),
//
//      ("veer", "Analyst", 65000, "2022-01-20", 8),
//
//      ("veena", "Manager", 120000, "2017-11-05", 15)
//
//    ).toDF("name", "designation", "current_salary", "join_date", "last_hike_percent")
//
//    val data1 = data.select(
//      col("*") ,
//      concat( upper(col("name")) , lit("@"), length(col("designation"))).as("career_identifier"),
//      (months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd"))/12).as("Years_in_Company"),
//      ( ( col("current_salary")*col("last_hike_percent") )/(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd"))/12) ).as("Growth_Index"),
//      when( ( ( col("current_salary")*col("last_hike_percent") )/(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd"))/12) ) > 200000 , lit("Fast_Track"))
//        .when( ( ( col("current_salary")*col("last_hike_percent") )/(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd"))/12) ) >= 200000 && ( ( col("current_salary")*col("last_hike_percent") )/(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd"))/12) ) <= 100000, lit("STEADY"))
//        .otherwise(lit("SLOW")).as("Growth_Category")
//
//
//    )
//
//    data1.show()

    //questions4
//    val data = List(
//
//      ("karthik", "Migration", 240, "2018-01-10", 80),
//
//      ("pratik", "Testing", 200, "2020-07-15", 30),
//
//      ("veer", "Analytics", 180, "2022-10-01", 10),
//
//      ("veena", "Recruitment", 220, "2019-03-05", 60)
//
//    ).toDF("name", "project" , "monthly_hours" , "join_date", "overtime_hours")
//
//    val data1 = data.select(
//      col("*"),
//      concat( substring(col("project"), 1, 3) , lit("_") , substring(col("name") , 1, 1) ).as("project_code"),
//      (col("monthly_hours")/4).as("average_weekly_hours"),
//      (col("overtime_hours")/(col("monthly_hours")/4)).as("overtime_ratio")
//    )
//
//    val data2 = data1.select(
//      col("*"),
//      when( col("average_weekly_hours") > 50 && col("overtime_ratio") > 0.25 , lit("Critical"))
//        .when( col("average_weekly_hours") >= 40 && col("average_weekly_hours") <= 50, lit("Warning"))
//        .otherwise(lit("Normal")).as("Burnout Status")
//    )
//
//    data2.show()

    ///question3
//    val data = List(
//
//      ("karthik", "Data", 110000, "2015-04-10", 200000),
//
//      ("pratik", "QA", 75000, "2020-06-01", 100000),
//
//      ("veer", "Data", 60000, "2022-08-15", 50000),
//
//      ("veena", "HR", 90000, "2017-02-20", 150000)
//
//    ).toDF("name", "dept", "base_salary", "join_date", "variable_pay")
//
//    val data1 = data.select(col("*"),
//      concat( initcap(col("name")) , lit("#") , year(to_date(col("join_date"),"yyyy-MM-dd")) ).as("employee_key"),
//      (col("base_salary") + col("variable_pay")).as("total_compensation"),
//      when( (months_between(current_date(), to_date(col("join_date"), "yyyy-MM-dd"))/12) < 3 , lit("FRESHER"))
//        .when( (months_between(current_date(), to_date(col("join_date"), "yyyy-MM-dd"))/12) >= 3 && (months_between(current_date(), to_date(col("join_date"), "yyyy-MM-dd"))/12) <= 6, lit("EXPERIENCED"))
//        .when( (months_between(current_date(), to_date(col("join_date"), "yyyy-MM-dd"))/12) === 6 , lit("VETERAN")).as("EXPERIENCE_SLAB")
//
//    )
//
//    val data2 = data1.select(
//      col("*"),
//      when(col("EXPERIENCE_SLAB") === "VETERAN" && col("total_compensation") < 1200000, lit("UNDERPAID"))
//        .when(col("EXPERIENCE_SLAB") === "FRESHER" && col("total_compensation") < 1000000, lit("OVERPAID"))
//        .otherwise(lit("FAIR"))
//        .as("FAIRNESS_FLAG")
//    )
//
//    data2.show()



    ///question 2

//    val data = List(
//
//      ("karthik", "Bangalore", 130000, "2016-06-01", 22),
//
//      ("pratik", "Pune", 85000, "2021-01-10", 18),
//
//      ("veer", "Delhi", 60000, "2023-02-15", 5),
//
//      ("veena", "Chennai", 95000, "2019-09-20", 10)
//
//    ).toDF("name", "location", "salary", "join_date", "leaves_taken")
//
//    val data1 = data.select(col("*"),
//      concat( upper(col("name")) , lit("-") , substring(col("location"),1,3)).as("employee_tag"),
//      months_between(current_date(), to_date(col("join_date"), "yyyy-MM-dd")).as("tenure_months"),
//      ( col("leaves_taken") / ( months_between(current_date(), to_date(col("join_date"), "yyyy-MM-dd"))* 12 )).as("leaves_intensity")
//    )
//
//
//
//
//    val data2 = data1.select(col("*"),
//      when(col("tenure_months") < 24 && col("leaves_intensity") > 15 , lit("VERY_HIGH"))
//        .when(col("tenure_months") >= 24 && col("tenure_months") <= 48 , lit("MEDIUM"))
//        .when(col("tenure_months") > 48 && col("leaves_intensity") < 5 , lit("LOW"))
//        .otherwise(lit("MODERATE")).as("ATTRITION_probability")
//    )
//
//    data2.show()
//    //////question 1
//     val data = List( ("karthik", "Data", 130000, "2017-06-10", Some(4.7)),
//      ("pratik", "QA", 85000, "2020-01-15", Some(3.8)),
//      ("veer", "Data", 60000, "2022-09-01", None),
//      ("veena", "HR", 95000, "2019-03-20", Some(2.9)) )
//
//
//    val data1 = spark.createDataFrame(data)
//
//    val data2 = data1.toDF("name", "dept", "monthly_salary", "last_promotion_date", "performance_score")
//
//    val data3 = data2.select(col("name"), col("dept"), col("monthly_salary"), col("last_promotion_date"), col("performance_score"),
//      concat(initcap(col("name")), lit("_"), upper(substring(col("dept"), 1, 2))).as("standardized_employee_id"),
//      (months_between(current_date(), to_date(col("last_promotion_date"), "yyyy-MM-dd"))/12).as("promotion_gap"),
//      when(col("monthly_salary") * 12 >= 1500000, lit("HIGH_COST"))
//        .when(col("monthly_salary") * 12 >= 900000 && col("monthly_salary") * 12 <= 1499999, lit("MID_COST"))
//        .otherwise(lit("LOW_COST")).as("Cost_level")
//    )
//
//    val data4 = data3.select(col("*"),
//      when(col("performance_score").isNull , lit("risk_unknown"))
//        .when(col("promotion_gap") > 4 && col("performance_score") < 3 , lit("high_risk"))
//        .when(col("promotion_gap") >= 2 && col("promotion_gap") <= 4 , lit("medium_risk"))
//        .otherwise(lit("low_risk")).as("risk_flag")
//    )
//
//    data4.show()

    ////Question 2



  }



}