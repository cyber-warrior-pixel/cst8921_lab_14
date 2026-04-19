(venv) PS C:\Users\mich17\Documents\GradProgramCloudComputing\Level_2\CST8921_Cloud_Industry_Trends\Labs\Lab14> python .\big_data_analytics_lab.py
26/04/12 20:21:09 WARN Shell: Did not find winutils.exe: java.io.FileNotFoundException: java.io.FileNotFoundException: HADOOP_HOME and hadoop.home.dir are unset. -see https://wiki.apache.org/hadoop/WindowsProblems
Setting default log level to "WARN".
To adjust logging level use sc.setLogLevel(newLevel). For SparkR, use setLogLevel(newLevel).
26/04/12 20:21:09 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
Spark session started successfully.
+---+--------------+--------+------+-----------+----------+--------+-------------------+--------------+
| id|transaction_id|customer|region|   category|unit_price|quantity|          timestamp|payment_method|
+---+--------------+--------+------+-----------+----------+--------+-------------------+--------------+
|  1|          T001|   Alice| North|Electronics|    899.99|       2|2024-01-05 10:30:00|   credit_card|
|  2|          T002|     Bob| South|   Clothing|      45.0|       3|2024-01-06 11:00:00|          cash|
|  3|          T003| Charlie|  East|Electronics|     199.5|       1|2024-01-06 14:20:00|    debit_card|
|  4|          T004|   Alice| North|       Food|      12.5|       5|2024-01-07 09:15:00|          cash|
|  5|          T005|   David|  West|Electronics|     450.0|       1|2024-01-08 16:45:00|   credit_card|
|  6|          T006|     Eve| South|       Food|      22.0|       4|2024-01-08 18:00:00|   credit_card|
|  7|          T007|   Frank| North|   Clothing|      75.0|       2|2024-01-09 13:30:00|    debit_card|
|  8|          T008|   Grace|  East|       Food|      33.0|       3|2024-01-10 10:00:00|          cash|
|  9|          T009|   Heidi|  West|Electronics|     600.0|       1|2024-02-01 12:00:00|   credit_card|
| 10|          T010|    Ivan| South|   Clothing|     110.0|       2|2024-02-02 15:30:00|    debit_card|
| 11|          T011|   Alice| North|Electronics|     250.0|       1|2024-02-03 09:00:00|   credit_card|
| 12|          T012|     Bob| South|       Food|      18.0|       6|2024-02-04 17:00:00|          cash|
| 13|          T013| Charlie|  East|   Clothing|      95.0|       1|2024-02-05 11:45:00|   credit_card|
| 14|          T014|   David|  West|       Food|       8.5|       2|2024-02-06 08:30:00|    debit_card|
| 15|          T015|     Eve| South|Electronics|     320.0|       1|2024-02-07 14:00:00|   credit_card|
| 16|          T016|   Frank| North|       Food|      55.0|       3|2024-03-01 10:15:00|          cash|
| 17|          T017|   Grace|  East|Electronics|     780.0|       2|2024-03-02 16:00:00|   credit_card|
| 18|          T018|   Heidi|  West|   Clothing|     200.0|       1|2024-03-03 12:30:00|    debit_card|
| 19|          T019|    Ivan| South|       Food|      40.0|       5|2024-03-04 09:45:00|          cash|
| 20|          T020|   Alice| North|Electronics|    999.99|       1|2024-03-05 11:00:00|   credit_card|
+---+--------------+--------+------+-----------+----------+--------+-------------------+--------------+


=======================================================
Part 1: Descriptive
=======================================================

+------+---------------+
|region|max(unit_price)|
+------+---------------+
| South|          320.0|
| North|         999.99|
|  East|          780.0|
|  West|          600.0|
+------+---------------+


=======================================================
Part 2: Diagnostic
=======================================================

credit card average:  684.7744444444444
cash average       :  128.25

=======================================================
Part 3: Window Functions
=======================================================

+---+--------------+--------+------+-----------+----------+--------+-------------------+--------------+------------------------+
| id|transaction_id|customer|region|   category|unit_price|quantity|          timestamp|payment_method|prev_transaction_revenue|
+---+--------------+--------+------+-----------+----------+--------+-------------------+--------------+------------------------+
|  1|          T001|   Alice| North|Electronics|    899.99|       2|2024-01-05 10:30:00|   credit_card|                    NULL|
|  4|          T004|   Alice| North|       Food|      12.5|       5|2024-01-07 09:15:00|          cash|             credit_card|
| 11|          T011|   Alice| North|Electronics|     250.0|       1|2024-02-03 09:00:00|   credit_card|                    cash|
| 20|          T020|   Alice| North|Electronics|    999.99|       1|2024-03-05 11:00:00|   credit_card|             credit_card|
|  2|          T002|     Bob| South|   Clothing|      45.0|       3|2024-01-06 11:00:00|          cash|                    NULL|
| 12|          T012|     Bob| South|       Food|      18.0|       6|2024-02-04 17:00:00|          cash|                    cash|
|  3|          T003| Charlie|  East|Electronics|     199.5|       1|2024-01-06 14:20:00|    debit_card|                    NULL|
| 13|          T013| Charlie|  East|   Clothing|      95.0|       1|2024-02-05 11:45:00|   credit_card|              debit_card|
|  5|          T005|   David|  West|Electronics|     450.0|       1|2024-01-08 16:45:00|   credit_card|                    NULL|
| 14|          T014|   David|  West|       Food|       8.5|       2|2024-02-06 08:30:00|    debit_card|             credit_card|
|  6|          T006|     Eve| South|       Food|      22.0|       4|2024-01-08 18:00:00|   credit_card|                    NULL|
| 15|          T015|     Eve| South|Electronics|     320.0|       1|2024-02-07 14:00:00|   credit_card|             credit_card|
|  7|          T007|   Frank| North|   Clothing|      75.0|       2|2024-01-09 13:30:00|    debit_card|                    NULL|
| 16|          T016|   Frank| North|       Food|      55.0|       3|2024-03-01 10:15:00|          cash|              debit_card|
|  8|          T008|   Grace|  East|       Food|      33.0|       3|2024-01-10 10:00:00|          cash|                    NULL|
| 17|          T017|   Grace|  East|Electronics|     780.0|       2|2024-03-02 16:00:00|   credit_card|                    cash|
|  9|          T009|   Heidi|  West|Electronics|     600.0|       1|2024-02-01 12:00:00|   credit_card|                    NULL|
| 18|          T018|   Heidi|  West|   Clothing|     200.0|       1|2024-03-03 12:30:00|    debit_card|             credit_card|
| 10|          T010|    Ivan| South|   Clothing|     110.0|       2|2024-02-02 15:30:00|    debit_card|                    NULL|
| 19|          T019|    Ivan| South|       Food|      40.0|       5|2024-03-04 09:45:00|          cash|              debit_card|
+---+--------------+--------+------+-----------+----------+--------+-------------------+--------------+------------------------+


=======================================================
Part 4: Feature Engineering
=======================================================

+--------------+-------------+-----+
|payment_method|high_quantity|count|
+--------------+-------------+-----+
|          cash|            0|    3|
|   credit_card|            0|    8|
|    debit_card|            0|    5|
|          cash|            1|    3|
|   credit_card|            1|    1|
+--------------+-------------+-----+


=======================================================
Part 5: Segmentation
=======================================================

+----------+-----+
|   segment|count|
+----------+-----+
|     Loyal|    5|
|High Value|    2|
| Low Value|    2|
+----------+-----+


=======================================================
Part 6: Anomaly Detection
=======================================================

2σ anomalies: 2
1.5σ anomalies: 2
More anomalies: 0

=======================================================
Part 7: Challenge
=======================================================

+------+------------------+---------------+-----------------+
|region|     total_revenue|avg_order_value|transaction_count|
+------+------------------+---------------+-----------------+
| South|            1071.0|          178.5|                6|
| North|3427.4700000000003|        571.245|                6|
|  East|            1953.5|        488.375|                4|
|  West|            1267.0|         316.75|                4|
+------+------------------+---------------+-----------------+

(venv) PS C:\Users\mich17\Documents\GradProgramCloudComputing\Level_2\CST8921_Cloud_Industry_Trends\Labs\Lab14> SUCCESS: The process with PID 24936 (child process of PID 16136) has been terminated.
SUCCESS: The process with PID 16136 (child process of PID 29316) has been terminated.
SUCCESS: The process with PID 29316 (child process of PID 19584) has been terminated.