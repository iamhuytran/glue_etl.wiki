
**The purpose of this project is to migrate files between S3 buckets. We accomplished this with Crawler and Glue.**

**Uploading the file to an S3 bucket in CSV format:**
![image](https://github.com/iamhuytran/glue_etl/assets/102829980/e99de5c5-807a-4ad4-8d9c-2ce312d8d9ab)

**Creating a Crawler for the CSV file in order to make a table in a Glue database:**
![image](https://github.com/iamhuytran/glue_etl/assets/102829980/e4a48e05-1995-4cf0-98e8-435a8c48a50e)

**Either use the visual ETL or write a script for the Glue job to perform the necessary mappings:**
![image](https://github.com/iamhuytran/glue_etl/assets/102829980/bd83e52c-f566-4e5b-96d1-7e6279cc6cd8)


import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

## Script generated for node AWS Glue Data Catalog
AWSGlueDataCatalog_node1709107214924 = glueContext.create_dynamic_frame.from_catalog(
    database="annual_reports_practice",
    table_name="annual_reports",
    transformation_ctx="AWSGlueDataCatalog_node1709107214924",
)

## Script generated for node Change Schema
ChangeSchema_node1709107250066 = ApplyMapping.apply(
    frame=AWSGlueDataCatalog_node1709107214924,
    mappings=[
        ("year", "long", "year", "long"),
        (
            "industry_aggregation_nzsioc",
            "string",
            "industry_aggregation_nzsioc",
            "string",
        ),
        ("industry_code_nzsioc", "string", "industry_code_nzsioc", "string"),
        ("industry_name_nzsioc", "string", "industry_name_nzsioc", "string"),
        ("units", "string", "units", "string"),
        ("variable_code", "string", "variable_code", "string"),
        ("variable_name", "string", "variable_name", "string"),
        ("variable_category", "string", "variable_category", "string"),
        ("value", "string", "value", "string"),
        ("industry_code_anzsic06", "string", "industry_code_anzsic06", "string"),
        ("partition_0", "string", "partition_0", "string"),
    ],
    transformation_ctx="ChangeSchema_node1709107250066",
)

## Script generated for node Amazon S3
AmazonS3_node1709107342754 = glueContext.write_dynamic_frame.from_options(
    frame=ChangeSchema_node1709107250066,
    connection_type="s3",
    format="glueparquet",
    connection_options={
        "path": "s3://aws-glue-demo-tutorial123/target-data-store/parquet-reports/",
        "partitionKeys": [],
    },
    format_options={"compression": "snappy"},
    transformation_ctx="AmazonS3_node1709107342754",
)

job.commit()


Running the Glue job results in the transformed table in the designated S3 bucket:
![image](https://github.com/iamhuytran/glue_etl/assets/102829980/66416def-2033-4842-86d0-6ee07956095d)

 



