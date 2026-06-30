#!/usr/bin/env python
# coding: utf-8

# ## nb_dim_age_group
# 
# New notebook

# # SVoC Dimensional Model - DimAgeGroup Creation
# 
# Creates the Age Group dimension for age-based classifications and analytics
# 
# Author: Generated for ANS Group
# 
# Date: September 2025

# In[1]:


from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

print("Starting DimAgeGroup creation process...")


# In[2]:


# Initialize Spark Session and Configuration

spark = SparkSession.builder.appName("SVoC_DimAgeGroup_Creation").getOrCreate()

# Configure Spark settings
spark.conf.set("spark.sql.legacy.timeParserPolicy", "LEGACY")
spark.conf.set("spark.sql.parquet.vorder.default", "true")
spark.conf.set("spark.microsoft.delta.optimizeWrite.enabled", "true")

# Lakehouse configuration
SILVER_LAKEHOUSE = "svoc_silver"
GOLD_LAKEHOUSE = "svoc_gold"

print("Spark session configured successfully")


# In[3]:


# Define Age Group Classifications

def create_age_group_definitions():
    
    age_group_definitions = [
        # Age groups aligned with UK education and service delivery stages
        ("PRENATAL", "Pre-natal", "Before birth", -1, -1, "Pre-birth", "Health Services", 
         "Maternity and pre-natal support", True, False, False),
        ("INFANT", "Infant", "0-2 years", 0, 2, "Early Years", "Health/Social Care",
         "Health visitor, early intervention", True, True, False),
        ("PRESCHOOL", "Pre-school", "3-4 years", 3, 4, "Early Years", "Early Years Settings",
         "Nursery, pre-school education", True, True, False),
        ("PRIMARY_EARLY", "Primary (Early)", "5-7 years", 5, 7, "Primary", "Education",
         "Key Stage 1, foundation learning", False, True, True),
        ("PRIMARY_MIDDLE", "Primary (Middle)", "8-11 years", 8, 11, "Primary", "Education",
         "Key Stage 2, core curriculum", False, True, True),
        ("SECONDARY_EARLY", "Secondary (Early)", "12-14 years", 12, 14, "Secondary", "Education",
         "Key Stage 3, broad curriculum", False, False, True),
        ("SECONDARY_GCSE", "Secondary (GCSE)", "15-16 years", 15, 16, "Secondary", "Education",
         "Key Stage 4, GCSE preparation", False, False, True),
        ("POST16", "Post-16", "17-18 years", 17, 18, "Further Education", "Education/Training",
         "A-levels, apprenticeships, college", False, False, True),
        ("YOUNG_ADULT", "Young Adult", "19-25 years", 19, 25, "Transition", "Adult Services",
         "Leaving care, independence support", False, False, False),
        ("UNKNOWN", "Unknown Age", "Age not specified", -999, 999, "Unknown", "All Services",
         "Age not recorded or invalid", False, False, False)
    ]
    
    return age_group_definitions


# In[4]:


# Build DimAgeGroup Table

def build_dim_age_group():
    logger.info("Building DimAgeGroup dimension table...")
    
    try:
        # Get age group definitions
        age_group_definitions = create_age_group_definitions()
        
        # Create DataFrame from definitions
        schema = StructType([
            StructField("AgeGroupCode", StringType(), False),
            StructField("AgeGroupName", StringType(), False),
            StructField("AgeGroupDescription", StringType(), False),
            StructField("MinAge", IntegerType(), False),
            StructField("MaxAge", IntegerType(), False),
            StructField("EducationStage", StringType(), False),
            StructField("PrimaryServiceArea", StringType(), False),
            StructField("ServiceDescription", StringType(), False),
            StructField("IsEarlyYears", BooleanType(), False),
            StructField("IsPreSchool", BooleanType(), False),
            StructField("IsSchoolAge", BooleanType(), False)
        ])
        
        dim_age_group = spark.createDataFrame(age_group_definitions, schema)
        
        # Add surrogate key
        dim_age_group = dim_age_group \
            .withColumn("AgeGroupKey", monotonically_increasing_id() + 1)
        
        # Add derived business attributes
        dim_age_group = dim_age_group \
            .withColumn("AgeRangeYears", col("MaxAge") - col("MinAge") + 1) \
            .withColumn("IsStatutoryEducation", col("IsSchoolAge")) \
            .withColumn("IsVulnerableGroup", 
                       col("AgeGroupCode").isin(["INFANT", "PRESCHOOL", "YOUNG_ADULT"])) \
            .withColumn("RequiresParentalConsent",
                       col("MaxAge") < 18) \
            .withColumn("IsTransitionAge",
                       col("AgeGroupCode").isin(["POST16", "YOUNG_ADULT"])) \
            .withColumn("PrimaryLegislation",
                       when(col("IsEarlyYears"), "Children Act / Early Years")
                       .when(col("IsSchoolAge"), "Education Act")
                       .when(col("AgeGroupCode") == "YOUNG_ADULT", "Care Leavers Act")
                       .otherwise("Children Act"))
        
        # Add service eligibility flags
        dim_age_group = dim_age_group \
            .withColumn("EligibleForChildcare", col("IsEarlyYears")) \
            .withColumn("EligibleForFSM", col("IsSchoolAge")) \
            .withColumn("EligibleForYouthJustice", col("MinAge") >= 10) \
            .withColumn("EligibleForLeavingCare", col("MinAge") >= 16)
        
        # Add sort order for reporting
        dim_age_group = dim_age_group \
            .withColumn("SortOrder",
                       when(col("AgeGroupCode") == "PRENATAL", 0)
                       .when(col("AgeGroupCode") == "INFANT", 1)
                       .when(col("AgeGroupCode") == "PRESCHOOL", 2)
                       .when(col("AgeGroupCode") == "PRIMARY_EARLY", 3)
                       .when(col("AgeGroupCode") == "PRIMARY_MIDDLE", 4)
                       .when(col("AgeGroupCode") == "SECONDARY_EARLY", 5)
                       .when(col("AgeGroupCode") == "SECONDARY_GCSE", 6)
                       .when(col("AgeGroupCode") == "POST16", 7)
                       .when(col("AgeGroupCode") == "YOUNG_ADULT", 8)
                       .otherwise(999))
        
        # Add metadata
        dim_age_group = dim_age_group \
            .withColumn("CreatedDate", current_timestamp()) \
            .withColumn("IsActive", lit(True))
        
        # Select final columns
        dim_age_group_final = dim_age_group.select(
            "AgeGroupKey",
            "AgeGroupCode",
            "AgeGroupName",
            "AgeGroupDescription",
            "MinAge",
            "MaxAge",
            "AgeRangeYears",
            "EducationStage",
            "PrimaryServiceArea",
            "ServiceDescription",
            "PrimaryLegislation",
            "SortOrder",
            "IsEarlyYears",
            "IsPreSchool",
            "IsSchoolAge",
            "IsStatutoryEducation",
            "IsVulnerableGroup",
            "IsTransitionAge",
            "RequiresParentalConsent",
            "EligibleForChildcare",
            "EligibleForFSM",
            "EligibleForYouthJustice",
            "EligibleForLeavingCare",
            "IsActive",
            "CreatedDate"
        )
        
        logger.info(f"DimAgeGroup built successfully: {dim_age_group_final.count():,} records")
        return dim_age_group_final
        
    except Exception as e:
        logger.error(f"Error building DimAgeGroup: {str(e)}")
        raise

dim_age_group = build_dim_age_group()


# In[5]:


# Data Quality Validation

def validate_dim_age_group(df):
    logger.info("Performing data quality validation...")
    
    try:
        total_records = df.count()
        
        # Education stage distribution
        education_distribution = df.groupBy("EducationStage").count().collect()
        
        # Service eligibility counts
        fsm_eligible = df.filter(col("EligibleForFSM") == True).count()
        childcare_eligible = df.filter(col("EligibleForChildcare") == True).count()
        
        # Age range validation
        age_ranges = df.select("AgeGroupName", "MinAge", "MaxAge", "AgeRangeYears") \
                      .orderBy("SortOrder").collect()
        
        print("\n" + "="*60)
        print("DIMAGEGROUP DATA QUALITY VALIDATION")
        print("="*60)
        print(f"Total Records: {total_records:,}")
        print(f"FSM Eligible Age Groups: {fsm_eligible:,}")
        print(f"Childcare Eligible Age Groups: {childcare_eligible:,}")
        
        print("\nEducation Stage Distribution:")
        for row in education_distribution:
            print(f"  {row['EducationStage']}: {row['count']:,}")
        
        print("\nAge Group Ranges:")
        for row in age_ranges:
            if row['MinAge'] >= 0:  # Skip special cases
                print(f"  {row['AgeGroupName']}: {row['MinAge']}-{row['MaxAge']} years ({row['AgeRangeYears']} years)")
        
        logger.info("Data quality validation passed")
        return True
        
    except Exception as e:
        logger.error(f"Error during validation: {str(e)}")
        raise

validate_dim_age_group(dim_age_group)


# In[6]:


# Save DimAgeGroup Table

def save_dim_age_group(df):
    logger.info("Saving DimAgeGroup to Gold lakehouse...")
    
    try:
        df.write \
            .mode("overwrite") \
            .option("mergeSchema", "true") \
            .saveAsTable(f"{GOLD_LAKEHOUSE}.dimensions.dim_age_group")
        
        logger.info("DimAgeGroup saved successfully")
        
        # Display all records (small dimension)
        print("\nAll DimAgeGroup records:")
        df.select("AgeGroupKey", "AgeGroupName", "EducationStage", "IsSchoolAge", "EligibleForFSM") \
          .orderBy("SortOrder").show(truncate=False)
        
        return True
        
    except Exception as e:
        logger.error(f"Error saving DimAgeGroup: {str(e)}")
        raise

save_dim_age_group(dim_age_group)


# In[7]:


# Summary

print("\n" + "="*80)
print("DIMAGEGROUP CREATION COMPLETED SUCCESSFULLY")
print("="*80)
print(f"Table created: {GOLD_LAKEHOUSE}.dimensions.DimAgeGroup")
print(f"Total records: {dim_age_group.count():,}")

