"""Clean the raw CMS claims and beneficiary files with PySpark and save them as Parquet."""

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW_DIR = "data/raw"
CLEAN_DIR = "data/clean"

INPATIENT_FILE = f"{RAW_DIR}/DE1_0_2008_to_2010_Inpatient_Claims_Sample_1.csv"
OUTPATIENT_FILE = f"{RAW_DIR}/DE1_0_2008_to_2010_Outpatient_Claims_Sample_1.csv"
BENEFICIARY_FILE = f"{RAW_DIR}/DE1_0_2008_Beneficiary_Summary_File_Sample_1.csv"

DIAGNOSIS_COLUMNS = [f"ICD9_DGNS_CD_{i}" for i in range(1, 11)]

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)


def to_date(column_name):
    """Turn text like '20100312' into a real date."""
    return F.to_date(F.col(column_name), "yyyyMMdd")


def read_raw(spark, path):
    """Read a raw CSV with every column as text, so Spark guesses nothing."""
    return spark.read.csv(path, header=True, inferSchema=False)


def clean_claims(raw, claim_type):
    """One row per claim (segments combined), with real types and an adjustment flag."""
    totals = raw.groupBy("CLM_ID").agg(
        F.sum(F.col("CLM_PMT_AMT").cast("decimal(12,2)")).cast("decimal(12,2)").alias("payment_amount"),
        F.count("*").alias("segment_count"),
    )
    first_segment = raw.filter(F.col("SEGMENT") == "1")
    claims = first_segment.join(totals, on="CLM_ID", how="inner")

    return claims.select(
        F.col("CLM_ID").alias("claim_id"),
        F.lit(claim_type).alias("claim_type"),
        F.col("DESYNPUF_ID").alias("patient_id"),
        to_date("CLM_FROM_DT").alias("claim_start_date"),
        to_date("CLM_THRU_DT").alias("claim_end_date"),
        F.col("PRVDR_NUM").alias("provider_id"),
        F.col("AT_PHYSN_NPI").alias("attending_physician_npi"),
        F.col("payment_amount"),
        (F.col("payment_amount") < 0).alias("is_adjustment"),
        F.col("segment_count"),
        *[F.col(c).alias(f"diagnosis_code_{i}") for i, c in enumerate(DIAGNOSIS_COLUMNS, start=1)],
    )


CHRONIC_CONDITIONS = {
    "SP_ALZHDMTA": "has_alzheimers",
    "SP_CHF": "has_heart_failure",
    "SP_CHRNKIDN": "has_kidney_disease",
    "SP_CNCR": "has_cancer",
    "SP_COPD": "has_copd",
    "SP_DEPRESSN": "has_depression",
    "SP_DIABETES": "has_diabetes",
    "SP_ISCHMCHT": "has_ischemic_heart_disease",
    "SP_OSTEOPRS": "has_osteoporosis",
    "SP_RA_OA": "has_arthritis",
    "SP_STRKETIA": "has_stroke",
}


def clean_beneficiaries(raw):
    """One row per patient, with real dates, readable sex, and true/false chronic conditions."""
    sex = (
        F.when(F.col("BENE_SEX_IDENT_CD") == "1", "male")
        .when(F.col("BENE_SEX_IDENT_CD") == "2", "female")
        .otherwise("unknown")
    )
    return raw.select(
        F.col("DESYNPUF_ID").alias("patient_id"),
        to_date("BENE_BIRTH_DT").alias("birth_date"),
        to_date("BENE_DEATH_DT").alias("death_date"),
        sex.alias("sex"),
        F.col("BENE_RACE_CD").alias("race_code"),
        F.col("SP_STATE_CODE").alias("state_code"),
        F.col("BENE_COUNTY_CD").alias("county_code"),
        *[(F.col(old) == "1").alias(new) for old, new in CHRONIC_CONDITIONS.items()],
    )


def main():
    spark = SparkSession.builder.appName("clean_claims").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    inpatient = clean_claims(read_raw(spark, INPATIENT_FILE), "inpatient")
    outpatient = clean_claims(read_raw(spark, OUTPATIENT_FILE), "outpatient")
    claims = inpatient.unionByName(outpatient)
    beneficiaries = clean_beneficiaries(read_raw(spark, BENEFICIARY_FILE))

    claims.write.mode("overwrite").parquet(f"{CLEAN_DIR}/claims")
    beneficiaries.write.mode("overwrite").parquet(f"{CLEAN_DIR}/beneficiaries")

    saved = spark.read.parquet(f"{CLEAN_DIR}/claims")
    log.info("Claims saved: %d", saved.count())
    log.info("  combined from 2 segments: %d", saved.filter("segment_count > 1").count())
    log.info("  adjustments (negative payment): %d", saved.filter("is_adjustment").count())
    log.info("Beneficiaries saved: %d", spark.read.parquet(f"{CLEAN_DIR}/beneficiaries").count())

    spark.stop()


if __name__ == "__main__":
    main()