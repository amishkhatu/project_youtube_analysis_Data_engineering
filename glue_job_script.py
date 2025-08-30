import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

predicate_pushdown ="region in ('gb','us')"
# -------- Read raw CSV from S3 --------
datasource0 = glueContext.create_dynamic_frame.from_catalog(
    database="de_youtube_raw",
    table_name="raw_statistics",
    transformation_ctx="datasource0",
    push_down_predicate=predicate_pushdown
)

# -------- Apply Schema Mapping (with corrected datatypes) --------
applymapping1 = ApplyMapping.apply(
    frame=datasource0,
    mappings=[
        ("video_id", "string", "video_id", "string"),
        ("trending_date", "string", "trending_date", "string"),
        ("title", "string", "title", "string"),
        ("channel_title", "string", "channel_title", "string"),
        ("category_id", "string", "category_id", "bigint"),        # bigint
        ("publish_time", "string", "publish_time", "string"),
        ("tags", "string", "tags", "string"),
        ("views", "string", "views", "bigint"),                    # bigint
        ("likes", "string", "likes", "bigint"),                    # bigint
        ("dislikes", "string", "dislikes", "bigint"),              # bigint
        ("comment_count", "string", "comment_count", "bigint"),    # bigint
        ("thumbnail_link", "string", "thumbnail_link", "string"),
        ("comments_disabled", "string", "comments_disabled", "boolean"),   # boolean
        ("ratings_disabled", "string", "ratings_disabled", "boolean"),     # boolean
        ("video_error_or_removed", "string", "video_error_or_removed", "boolean"), # boolean
        ("description", "string", "description", "string"),
        ("region", "string", "region", "string"),
    ],
    transformation_ctx="applymapping1"
)

# -------- Resolve Choice (in case of ambiguous types) --------
resolvechoice2 = ResolveChoice.apply(
    frame=applymapping1,
    choice="make_struct",
    transformation_ctx="resolvechoice2"
)

# -------- Drop Null Fields --------
dropnullfields3 = DropNullFields.apply(
    frame=resolvechoice2,
    transformation_ctx="dropnullfields3"
)



# -------- Convert DynamicFrame to DataFrame and coalesce to 1 file --------
datasink1 = dropnullfields3.toDF().coalesce(1)

# -------- Convert back to DynamicFrame --------
df_final_output = DynamicFrame.fromDF(datasink1, glueContext, "df_final_output")


# -------- Write output to S3 in Parquet --------
datasink4 = glueContext.write_dynamic_frame.from_options(
    frame=df_final_output,
    connection_type="s3",
    format="parquet",
    connection_options={
        "path": "s3://de-youtube-analysis-amish-cleaned/youtube/raw_statistics/",
        "partitionKeys": ["region"]
    },
    transformation_ctx="datasink4"
)

job.commit()
