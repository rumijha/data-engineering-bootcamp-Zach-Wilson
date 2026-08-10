## PySpark Testing - SQL-to-Spark Migration & Unit Testing

#### Introduction
This project is part of the Zach Wilson Data Engineer Bootcamp, focusing on PySpark Testing. The assignment involves migrating dimensional modeling queries from PostgreSQL to PySpark. The core objectives include restructuring queries into testable job functions and writing rigorous unit tests using fabricated input data and explicit expected output DataFrames validated with the `chispa` library.

#### Project Description
In this project, I ported two data pipelines (cumulative table generation and SCD Type 2 history) into PySpark. The logic was decoupled from database I/O by utilizing a function-based architecture (`do_*_transformation`), enabling isolated unit testing without live database connections. I implemented testing suites that verify complex transformations involving nested array structs and window-based change detection logic. 

#### Spark Pipeline Architecture

###### Transformation Strategies
* **SparkSQL Adaptation:** Translated PostgreSQL syntax into SparkSQL equivalents, swapping `ARRAY_AGG(ROW(...))` for `ARRAY_AGG(STRUCT(...))` and using Spark's `concat()` for array manipulation.
* **Native DataFrame API:** Converted complex backfill queries to the native PySpark DataFrame API, utilizing window functions (`lag`, `sum`) and grouping to calculate Type 2 Slowly Changing Dimension boundaries without relying on raw SQL strings.

###### Unit Testing Framework
* **Schema-Aware Equality:** Enforced strict schema definitions using PySpark's `StructType` and `StructField`, including complex nested `ArrayType` structures.
* **Chispa Assertions:** Used the `chispa` library's `assert_df_equality(ignore_nullable=True)` to accurately compare the output DataFrames against manually crafted expected DataFrames.
* **Targeted Test Cases:** Designed specific mock data scenarios, such as mid-period `quality_class` transitions, to guarantee that the window boundaries (`start_date`, `end_date`) compute correctly under edge cases.

#### Project Files
The project is broken down into the following operational scripts and testing modules:

*   *actor_job.py*: A SparkSQL job that performs the cumulative actor films transformation.
    *   Adapts PostgreSQL array concatenation to SparkSQL using `ARRAY_AGG(STRUCT(filmid, film, votes, rating))` and `concat(ly.films, ty.films)`.
    *   Isolates the transformation logic inside a `do_actor_film_transformation(spark, actors_df, films_df)` function.
    *   Registers input DataFrames as temporary views (`createOrReplaceTempView`) to execute the SQL logic independently of live database connections.

*   *actor_history_job.py*: A PySpark DataFrame API job that computes SCD Type 2 history.
    *   Replaces raw SQL with native PySpark functions like `Window.partitionBy("actor").orderBy("current_year")`.
    *   Uses `lag()` to detect changes in an actor's `quality_class` or `is_active` status across years.
    *   Generates an `actor_status_flag` by computing a cumulative `sum()` over an unbounded preceding window to group consecutive unchanged periods.
    *   Applies a `groupBy` and aggregate functions (`spark_min`, `spark_max`) to collapse stable periods into singular rows with accurate `start_date` and `end_date` bounds.

*   *test_actor.py*: The unit test suite for the cumulative actor job.
    *   Defines explicit `StructType` schemas for the inputs, particularly handling the nested `ArrayType` of `film_stats` structs.
    *   Constructs minimal fake input DataFrames: one existing actor from 1972 with an empty films array, and two new films released in 1973.
    *   Asserts that the transformation correctly concatenates the films array, updates the actor's `quality_class` to "good", and dynamically sets `is_active = True`.
    *   Verifies dataframe equality using `chispa.assert_df_equality`.

*   *test_actor_history.py*: The unit test suite for the SCD Type 2 history job.
    *   Crafts a 5-row mock dataset spanning two different actors between 1971 and 1973.
    *   Intentionally injects a `quality_class` transition mid-period for both actors to test the change-detection logic.
    *   Validates that the SCD transformation outputs the correct four rows, confirming that the window logic properly resets on state changes and assigns the correct `start_date` and `end_date` bounds.

#### How To Run the Project
1. Install testing dependencies in your Python environment: `pip install pyspark chispa pytest`.
2. Run the test suite using `pytest src/tests/` from your terminal to execute `test_actor.py` and `test_actor_history.py`.
3. To run the actual data jobs on a cluster, use `spark-submit` pointing to `src/jobs/actor_job.py` or `src/jobs/actor_history_job.py`.
