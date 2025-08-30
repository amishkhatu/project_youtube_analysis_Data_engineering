# part 2 of youtube analytics project

> > create another crawler name de-youtube-raw-csv-crawler-01 select 3
> > path \> youtube/ rawstatistics select IAM row s3-glue select raw
> > database create \>\> run now we can see the table raw statistics
> > having the data that is added it is partitioned data as region

> > as we get the error due to different datatypes between category and
> > id we need to go into glue jon which we created and we need to
> > change the type to int for both and some other feilds like
> > likes,comments etc

for this \>\> keep the datatype change in data catelog \>\> delete our
testing json files \>\> confirm append in lambda \>\> copy again all
data, from local \>\> add s3 trigger

> > so as we now changed the glue catelog and then we deleted and
> > impoter that file again we got the correct data type in that which
> > is not giving error

now we need to do the processing on all the json files stored in raw
version and we need to move it to cleaned version bucket. for this we
will now create job \>\> name de-youtube-cleaned-csv-to-parquet-etl-job
\>\> slect iam \>\> enable cloudwatch \>\> select raw data csv , that
can be a db as well , but however it wll parse csv while bringing data
\>\> this is source data \>\> add trasnformation type change-schema
\>\>add target data - s3 \>\> parket \>\> use the same path of raw
youtube/ rawstatistics but change the main bucket name put it in
cleansed bucket. \>\> now we need to change the schema as well as we
want make same for both target and source.

> > we have code in directory use that to make a job by script
> > (important) this is spark job which we are creating to make a
> > cleaner verion of our bucket

> > now we need to crawl this data cleaned data \>\>
> > de-youtube-clean-csv-crawler-csv_to_parket choose iM, DB \>\>
> > DB_youtuber_cleaned

> > in lambda create lambda trigger when any new file comes in
> > raw_stateistics/ and lamda shopuld run and process the data into
> > clean parket file and put it in new clean bucket so, add trigger ,
> > select s3 , all events , provide path (key) , type json deleted
> > files and test whether its woerking when added new files auto parket
> > files should be created now

> > now we have workd with raw bucket \>\> cleaned bucket

now we need to work for the reporting analysis and build a reporting
layer \>\>now we create a job which will work on our new cleaned bucket
and make changes or add new changes in the reporting_analytics bucket
\>\> create visual bucket \>\> we need tto create join between two
tables \>\> so use to source data as data-catelog \>\>
db_youtube_cleaned \> raw_stats table and another table
raw_stats_refrence \>\> use transformantion as join , join both table \>
category id = id \>\> use target as s3 (create -
reporting-analuysis-bucket ) parket snappy \>\> we need to also store
this output in db, create new db for this output, so create database
db_yoputube_analysis_final \>\> choose db \>\> give table name \>\>
final_analy \>\> patition key \> regin \> categoryid \>\> create \> run
\>\> save job\`1

> > as we run our job we are able to see the the output files getting
> > written inside the analytic bucket based on region goto athenina,
> > peview the table final table , we can see the final output

> > now for visualization go to aws console and goto quicksight register
> > on quicksight account name - emailid configure \>\> security and
> > permission \>\> manage \>\> s3 \>\> select all buckets \>\> same
> > region should be there for quicksight import dataset \>\> sleect
> > athena \>\> GIVe any name for the dashboard \>\> select database
> > \>\> final_db \>\> preview \>\> save and publish \>\> create
> > analysis \>\> now we can see a interface where we can build our
> > dashboard from the columns of the table , use the columns and start
> > creating reports and publish.
