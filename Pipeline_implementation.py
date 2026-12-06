## Bronze layer
from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col,
    current_timestamp
)
SOURCE_PATH = "/Volumes/healthcare/healthcare_schema/landing/"
def read_csv(file_name):
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )
def add_bronze_metadata(df):
    return (
        df
        .withColumn(
            "ingestion_timestamp",
            current_timestamp()
        )
        .withColumn(
            "source_file_name",
            col("_metadata.file_path")
        )
    )
@dp.table(name="bronze_patients")
def bronze_patients():
    return add_bronze_metadata(
        read_csv("patients.csv")
    )
@dp.table(name="bronze_appointments")
def bronze_appointments():
    return add_bronze_metadata(
        read_csv("appointments.csv")
    )
@dp.table(name="bronze_admissions")
def bronze_admissions():
    return add_bronze_metadata(
        read_csv("admissions.csv")
    )
@dp.table(name="bronze_billing")
def bronze_billing():
    return add_bronze_metadata(
        read_csv("billing.csv")
    )

## Silver transformation layer
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window
def clean_text(df, columns):
    for column_name in columns:
        df = df.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )
    return df
def to_date_safe(df, column_name, date_format):
    return df.withColumn(
        column_name,
        F.expr(
            f"try_to_timestamp({column_name}, '{date_format}')"
        ).cast("date")
    )
def to_timestamp_safe(df, column_name, timestamp_format):
    return df.withColumn(
        column_name,
        F.expr(
            f"try_to_timestamp({column_name}, '{timestamp_format}')"
        )
    )
def to_number_safe(df, column_name, data_type):
    return df.withColumn(
        column_name,
        F.expr(
            f"try_cast({column_name} AS {data_type})"
        )
    )
def add_validation(df, rules):
    rejection_reasons = [
        F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(reason)
        )
        for condition, reason in rules
    ]
    df = (
        df
        .withColumn(
            "validation_reason",
            F.concat_ws("; ", *rejection_reasons)
        )
        .withColumn(
            "record_status",
            F.when(
                F.col("validation_reason") == "",
                F.lit("VALID")
            ).otherwise(F.lit("REJECTED"))
        )
    )
    return df
def add_duplicate_rule(df, key_column):
    duplicate_window = (
        Window
        .partitionBy(key_column)
    )
    return df.withColumn(
        "duplicate_count",
        F.count("*").over(duplicate_window)
    )
def add_rejection_metadata(df):
    return (
        df
        .withColumn(
            "rejected_timestamp",
            F.current_timestamp()
        )
    )

## Patients Silver

@dp.materialized_view(name="silver_patients_validated")
def silver_patients_validated():
    df = spark.read.table("bronze_patients")
    df = clean_text(
        df,
        [
            "patient_id",
            "patient_name",
            "gender",
            "city",
            "insurance_type"
        ]
    )
    df = (
        df
        .withColumn("patient_name", F.initcap("patient_name"))
        .withColumn("gender", F.upper("gender"))
        .withColumn("city", F.initcap("city"))
        .withColumn("insurance_type", F.upper("insurance_type"))
    )
    df = to_date_safe(df, "date_of_birth", "yyyy-MM-dd")
    df = to_date_safe(df, "registration_date", "yyyy-MM-dd")
    df = add_duplicate_rule(df, "patient_id")
    rules = [
        (
            F.col("patient_id").isNotNull() &
            (F.col("patient_id") != ""),
            "MISSING_PATIENT_ID"
        ),
        (
            F.col("patient_name").isNotNull() &
            (F.col("patient_name") != ""),
            "MISSING_PATIENT_NAME"
        ),
        (
            F.col("gender").isin("MALE", "FEMALE", "OTHER"),
            "INVALID_GENDER"
        ),
        (
            F.col("date_of_birth").isNotNull() &
            (F.col("date_of_birth") <= F.current_date()),
            "INVALID_DATE_OF_BIRTH"
        ),
        (
            F.col("insurance_type").isin(
                "PRIVATE",
                "GOVERNMENT",
                "CORPORATE",
                "SELF_PAY"
            ),
            "INVALID_INSURANCE_TYPE"
        ),
        (
            F.col("registration_date").isNotNull(),
            "INVALID_REGISTRATION_DATE"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_PATIENT_ID"
        )
    ]
    return add_validation(df, rules)
@dp.materialized_view(name="silver_patients")
def silver_patients():
    return (
        spark.read.table("silver_patients_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )
@dp.materialized_view(name="silver_patients_rejected")
def silver_patients_rejected():
    df = (
        spark.read.table("silver_patients_validated")
        .filter(F.col("record_status") == "REJECTED")
    )
    return add_rejection_metadata(df)

## Appointments Silver

@dp.materialized_view(name="silver_appointments_validated")
def silver_appointments_validated():
    df = spark.read.table("bronze_appointments")
    df = clean_text(
        df,
        [
            "appointment_id",
            "patient_id",
            "branch_id",
            "branch_name",
            "department",
            "doctor_id",
            "doctor_name",
            "appointment_status"
        ]
    )
    df = (
        df
        .withColumn("branch_name", F.initcap("branch_name"))
        .withColumn("department", F.initcap("department"))
        .withColumn("doctor_name", F.initcap("doctor_name"))
        .withColumn("appointment_status", F.upper("appointment_status"))
    )
    df = to_date_safe(df, "appointment_date", "yyyy-MM-dd")
    for column_name in [
        "scheduled_time",
        "check_in_time",
        "consultation_start",
        "consultation_end"
    ]:
        df = to_timestamp_safe(
            df,
            column_name,
            "yyyy-MM-dd HH:mm:ss"
        )


    df = add_duplicate_rule(df, "appointment_id")


    rules = [
        (
            F.col("appointment_id").isNotNull() &
            (F.col("appointment_id") != ""),
            "MISSING_APPOINTMENT_ID"
        ),
        (
            F.col("patient_id").isNotNull() &
            (F.col("patient_id") != ""),
            "MISSING_PATIENT_ID"
        ),
        (
            F.col("branch_id").isNotNull() &
            (F.col("branch_id") != ""),
            "MISSING_BRANCH_ID"
        ),
        (
            F.col("department").isNotNull() &
            (F.col("department") != ""),
            "MISSING_DEPARTMENT"
        ),
        (
            F.col("doctor_id").isNotNull() &
            (F.col("doctor_id") != ""),
            "MISSING_DOCTOR_ID"
        ),
        (
            F.col("appointment_date").isNotNull(),
            "INVALID_APPOINTMENT_DATE"
        ),
        (
            F.col("scheduled_time").isNotNull(),
            "INVALID_SCHEDULED_TIME"
        ),
        (
            F.col("appointment_status").isin(
                "COMPLETED",
                "NO_SHOW",
                "CANCELLED"
            ),
            "INVALID_APPOINTMENT_STATUS"
        ),
        (
            (F.col("appointment_status") != "COMPLETED") |
            (
                F.col("check_in_time").isNotNull() &
                F.col("consultation_start").isNotNull() &
                F.col("consultation_end").isNotNull() &
                (F.col("check_in_time") <= F.col("consultation_start")) &
                (F.col("consultation_start") < F.col("consultation_end"))
            ),
            "INVALID_VISIT_TIMES"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_APPOINTMENT_ID"
        )
    ]
    return add_validation(df, rules)
@dp.materialized_view(name="silver_appointments")
def silver_appointments():
    return (
        spark.read.table("silver_appointments_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )
@dp.materialized_view(name="silver_appointments_rejected")
def silver_appointments_rejected():
    df = (
        spark.read.table("silver_appointments_validated")
        .filter(F.col("record_status") == "REJECTED")
    )
    return add_rejection_metadata(df)

## Admissions Silver

@dp.materialized_view(name="silver_admissions_validated")
def silver_admissions_validated():
    df = spark.read.table("bronze_admissions")
    df = clean_text(
        df,
        [
            "admission_id",
            "patient_id",
            "appointment_id",
            "branch_id",
            "branch_name",
            "ward_type",
            "bed_id",
            "admission_status"
        ]
    )
    df = (
        df
        .withColumn("branch_name", F.initcap("branch_name"))
        .withColumn("ward_type", F.upper("ward_type"))
        .withColumn("bed_id", F.upper("bed_id"))
        .withColumn("admission_status", F.upper("admission_status"))
    )
    df = to_timestamp_safe(
        df,
        "admission_time",
        "yyyy-MM-dd HH:mm:ss"
    )
    df = to_timestamp_safe(
        df,
        "discharge_time",
        "yyyy-MM-dd HH:mm:ss"
    )
    df = add_duplicate_rule(df, "admission_id")
    rules = [
        (
            F.col("admission_id").isNotNull() &
            (F.col("admission_id") != ""),
            "MISSING_ADMISSION_ID"
        ),
        (
            F.col("patient_id").isNotNull() &
            (F.col("patient_id") != ""),
            "MISSING_PATIENT_ID"
        ),
        (
            F.col("branch_id").isNotNull() &
            (F.col("branch_id") != ""),
            "MISSING_BRANCH_ID"
        ),
        (
            F.col("bed_id").isNotNull() &
            (F.col("bed_id") != ""),
            "MISSING_BED_ID"
        ),
        (
            F.col("ward_type").isin(
                "GENERAL",
                "ICU",
                "MATERNITY",
                "PEDIATRIC",
                "SURGICAL"
            ),
            "INVALID_WARD_TYPE"
        ),
        (
            F.col("admission_time").isNotNull(),
            "INVALID_ADMISSION_TIME"
        ),
        (
            F.col("admission_status").isin(
                "ADMITTED",
                "DISCHARGED"
            ),
            "INVALID_ADMISSION_STATUS"
        ),
        (
            (
                (F.col("admission_status") == "DISCHARGED") &
                F.col("discharge_time").isNotNull() &
                (F.col("discharge_time") > F.col("admission_time"))
            ) |
            (
                (F.col("admission_status") == "ADMITTED") &
                F.col("discharge_time").isNull()
            ),
            "INVALID_DISCHARGE_TIME"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_ADMISSION_ID"
        )
    ]
    return add_validation(df, rules)
@dp.materialized_view(name="silver_admissions")
def silver_admissions():
    return (
        spark.read.table("silver_admissions_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )
@dp.materialized_view(name="silver_admissions_rejected")
def silver_admissions_rejected():
    df = (
        spark.read.table("silver_admissions_validated")
        .filter(F.col("record_status") == "REJECTED")
    )
    return add_rejection_metadata(df)

##  Billing Silver

@dp.materialized_view(name="silver_billing_validated")
def silver_billing_validated():
    df = spark.read.table("bronze_billing")
    df = clean_text(
        df,
        [
            "bill_id",
            "patient_id",
            "branch_id",
            "branch_name",
            "appointment_id",
            "admission_id",
            "bill_type",
            "payment_status"
        ]
    )
    df = (
        df
        .withColumn("branch_name", F.initcap("branch_name"))
        .withColumn("bill_type", F.upper("bill_type"))
        .withColumn("payment_status", F.upper("payment_status"))
    )
    df = to_date_safe(df, "bill_date", "yyyy-MM-dd")
    for column_name in [
        "total_amount",
        "insurance_covered",
        "amount_paid"
    ]:


        df = to_number_safe(df, column_name, "double")
    df = add_duplicate_rule(df, "bill_id")
    outstanding_amount = F.round(
        F.col("total_amount") -
        F.col("insurance_covered") -
        F.col("amount_paid"),
        2
    )
    rules = [
        (
            F.col("bill_id").isNotNull() &
            (F.col("bill_id") != ""),
            "MISSING_BILL_ID"
        ),
        (
            F.col("patient_id").isNotNull() &
            (F.col("patient_id") != ""),
            "MISSING_PATIENT_ID"
        ),
        (
            F.col("branch_id").isNotNull() &
            (F.col("branch_id") != ""),
            "MISSING_BRANCH_ID"
        ),
        (
            F.col("bill_date").isNotNull(),
            "INVALID_BILL_DATE"
        ),
        (
            F.col("bill_type").isin(
                "CONSULTATION",
                "ADMISSION"
            ),
            "INVALID_BILL_TYPE"
        ),
        (
            (
                (F.col("bill_type") == "CONSULTATION") &
                F.col("appointment_id").isNotNull() &
                (F.col("appointment_id") != "")
            ) |
            (
                (F.col("bill_type") == "ADMISSION") &
                F.col("admission_id").isNotNull() &
                (F.col("admission_id") != "")
            ),
            "INVALID_BILL_REFERENCE"
        ),
        (
            F.col("total_amount").isNotNull() &
            (F.col("total_amount") >= 0),
            "INVALID_TOTAL_AMOUNT"
        ),
        (
            F.col("insurance_covered").isNotNull() &
            (F.col("insurance_covered") >= 0),
            "INVALID_INSURANCE_AMOUNT"
        ),
        (
            F.col("amount_paid").isNotNull() &
            (F.col("amount_paid") >= 0),
            "INVALID_PAID_AMOUNT"
        ),
        (
            outstanding_amount >= 0,
            "AMOUNT_EXCEEDS_TOTAL"
        ),
        (
            F.col("payment_status").isin(
                "PAID",
                "PARTIAL",
                "UNPAID"
            ),
            "INVALID_PAYMENT_STATUS"
        ),
        (
            (
                (F.col("payment_status") == "PAID") &
                (outstanding_amount == 0)
            ) |
            (
                (F.col("payment_status") == "PARTIAL") &
                (F.col("amount_paid") > 0) &
                (outstanding_amount > 0)
            ) |
            (
                (F.col("payment_status") == "UNPAID") &
                (F.col("amount_paid") == 0) &
                (outstanding_amount > 0)
            ),
            "PAYMENT_STATUS_MISMATCH"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_BILL_ID"
        )
    ]
    return add_validation(df, rules)
@dp.materialized_view(name="silver_billing")
def silver_billing():
    return (
        spark.read.table("silver_billing_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )
@dp.materialized_view(name="silver_billing_rejected")
def silver_billing_rejected():
    df = (
        spark.read.table("silver_billing_validated")
        .filter(F.col("record_status") == "REJECTED")
    )
    return add_rejection_metadata(df)

## Gold Analysis layer
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

## Appointment Performance
@dp.materialized_view(name="gold_appointment_performance")
def gold_appointment_performance():
    df = spark.read.table("silver_appointments")
    completed = F.col("appointment_status") == "COMPLETED"
    df = (
        df
        .withColumn(
            "wait_minutes",
            F.when(
                completed,
                (
                    F.unix_timestamp("consultation_start") -
                    F.unix_timestamp("check_in_time")
                ) / 60
            )
        )
        .withColumn(
            "delay_minutes",
            F.when(
                completed,
                (
                    F.unix_timestamp("consultation_start") -
                    F.unix_timestamp("scheduled_time")
                ) / 60
            )
        )
        .withColumn(
            "consultation_minutes",
            F.when(
                completed,
                (
                    F.unix_timestamp("consultation_end") -
                    F.unix_timestamp("consultation_start")
                ) / 60
            )
        )
    )


    result = (
        df
        .groupBy(
            "appointment_date",
            "branch_id",
            "branch_name",
            "department"
        )
        .agg(
            F.count("appointment_id").alias("total_appointments"),
            F.sum(
                F.when(completed, 1).otherwise(0)
            ).alias("completed_appointments"),
            F.sum(
                F.when(F.col("appointment_status") == "NO_SHOW", 1)
                .otherwise(0)
            ).alias("no_show_appointments"),
            F.sum(
                F.when(F.col("appointment_status") == "CANCELLED", 1)
                .otherwise(0)
            ).alias("cancelled_appointments"),
            F.coalesce(
                F.sum("wait_minutes"), F.lit(0.0)
            ).alias("total_wait_minutes"),
            F.coalesce(
                F.sum("delay_minutes"), F.lit(0.0)
            ).alias("total_delay_minutes"),
            F.coalesce(
                F.sum("consultation_minutes"), F.lit(0.0)
            ).alias("total_consultation_minutes")
        )
        .withColumn(
            "avg_wait_minutes",
            F.when(
                F.col("completed_appointments") > 0,
                F.round(
                    F.col("total_wait_minutes") /
                    F.col("completed_appointments"),
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "avg_delay_minutes",
            F.when(
                F.col("completed_appointments") > 0,
                F.round(
                    F.col("total_delay_minutes") /
                    F.col("completed_appointments"),
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "no_show_rate_percentage",
            F.when(
                F.col("total_appointments") > 0,
                F.round(
                    F.col("no_show_appointments") /
                    F.col("total_appointments") * 100,
                    2
                )
            ).otherwise(0)
        )
    )
    return result

## Doctor Workload
@dp.materialized_view(name="gold_doctor_workload")
def gold_doctor_workload():


    df = spark.read.table("silver_appointments")


    completed = F.col("appointment_status") == "COMPLETED"


    df = df.withColumn(
        "consultation_minutes",
        F.when(
            completed,
            (
                F.unix_timestamp("consultation_end") -
                F.unix_timestamp("consultation_start")
            ) / 60
        )
    )


    result = (
        df
        .groupBy(
            "doctor_id",
            "doctor_name",
            "department",
            "branch_id",
            "branch_name"
        )
        .agg(
            F.count("appointment_id").alias("total_appointments"),
            F.sum(
                F.when(completed, 1).otherwise(0)
            ).alias("completed_appointments"),
            F.sum(
                F.when(F.col("appointment_status") == "NO_SHOW", 1)
                .otherwise(0)
            ).alias("no_show_appointments"),
            F.sum(
                F.when(F.col("appointment_status") == "CANCELLED", 1)
                .otherwise(0)
            ).alias("cancelled_appointments"),
            F.countDistinct(
                F.when(completed, F.col("patient_id"))
            ).alias("unique_patients_seen"),
            F.coalesce(
                F.sum("consultation_minutes"), F.lit(0.0)
            ).alias("total_consultation_minutes")
        )
        .withColumn(
            "avg_consultation_minutes",
            F.when(
                F.col("completed_appointments") > 0,
                F.round(
                    F.col("total_consultation_minutes") /
                    F.col("completed_appointments"),
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "completion_rate_percentage",
            F.when(
                F.col("total_appointments") > 0,
                F.round(
                    F.col("completed_appointments") /
                    F.col("total_appointments") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


    return result

## Bed Utilization
@dp.materialized_view(name="gold_bed_utilization")
def gold_bed_utilization():


    df = spark.read.table("silver_admissions")


    discharged = F.col("admission_status") == "DISCHARGED"


    df = (
        df
        .withColumn(
            "admission_date",
            F.to_date("admission_time")
        )
        .withColumn(
            "stay_hours",
            F.when(
                discharged,
                (
                    F.unix_timestamp("discharge_time") -
                    F.unix_timestamp("admission_time")
                ) / 3600
            )
        )
    )


    result = (
        df
        .groupBy(
            "admission_date",
            "branch_id",
            "branch_name",
            "ward_type"
        )
        .agg(
            F.count("admission_id").alias("total_admissions"),
            F.countDistinct("bed_id").alias("distinct_beds_used"),
            F.sum(
                F.when(discharged, 1).otherwise(0)
            ).alias("discharged_patients"),
            F.sum(
                F.when(F.col("admission_status") == "ADMITTED", 1)
                .otherwise(0)
            ).alias("currently_admitted"),
            F.coalesce(
                F.sum("stay_hours"), F.lit(0.0)
            ).alias("total_stay_hours")
        )
        .withColumn(
            "avg_length_of_stay_hours",
            F.when(
                F.col("discharged_patients") > 0,
                F.round(
                    F.col("total_stay_hours") /
                    F.col("discharged_patients"),
                    2
                )
            ).otherwise(0)
        )
    )


    return result

## Billing Summary
@dp.materialized_view(name="gold_billing_summary")
def gold_billing_summary():


    billing = spark.read.table("silver_billing")


    patients = spark.read.table("silver_patients")


    df = billing.join(
        patients.select(
            "patient_id",
            "insurance_type"
        ),
        on="patient_id",
        how="left"
    )


    df = (
        df
        .withColumn(
            "insurance_type",
            F.coalesce(F.col("insurance_type"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "outstanding_amount",
            F.round(
                F.col("total_amount") -
                F.col("insurance_covered") -
                F.col("amount_paid"),
                2
            )
        )
    )


    result = (
        df
        .groupBy(
            "bill_date",
            "branch_id",
            "branch_name",
            "bill_type",
            "insurance_type"
        )
        .agg(
            F.count("bill_id").alias("total_bills"),
            F.round(
                F.sum("total_amount"), 2
            ).alias("total_billed_amount"),
            F.round(
                F.sum("insurance_covered"), 2
            ).alias("total_insurance_covered"),
            F.round(
                F.sum("amount_paid"), 2
            ).alias("total_patient_paid"),
            F.round(
                F.sum("outstanding_amount"), 2
            ).alias("total_outstanding_amount"),
            F.sum(
                F.when(F.col("payment_status") != "PAID", 1)
                .otherwise(0)
            ).alias("unpaid_or_partial_bills")
        )
        .withColumn(
            "collection_rate_percentage",
            F.when(
                F.col("total_billed_amount") > 0,
                F.round(
                    (
                        F.col("total_insurance_covered") +
                        F.col("total_patient_paid")
                    ) /
                    F.col("total_billed_amount") * 100,
                    2
                )
            ).otherwise(0)
        )
    )
    return result
