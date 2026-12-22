#!/bin/bash
#Script to submit as an AWS EMR Serverless job run.

#For this script to work, it is necessary to install and configure the AWS CLI.
#In AWS EMR Studio, an application should be configured, with the appropriate execution role.
#Then the application ID and role can be copied to here.

#Tokyo
#APPLICATION_ID=00f7eiiu6qg5p12h

#US-east-1, shuffle-optimized storage
APPLICATION_ID=00f7jce5kld68609
ROLE_ARN=arn:aws:iam::362032979160:role/service-role/AmazonEMR-ExecutionRole-1797683446143

#US-east-1, serverless storage
#APPLICATION_ID=00gb6au9j90afu09
#ROLE_ARN=arn:aws:iam::362032979160:role/service-role/AmazonEMR-ExecutionRole-1797695600866

REGION=us-east-1

JAR=s3://jnp-bio-us/slacken-sra/Hypercut-assembly-0.1.0-sra.jar

#Turn off paging for output
export AWS_PAGER=""

ENTRY_ARGS="\"$1\""
shift
for PARAM in $*
do
  ENTRY_ARGS="$ENTRY_ARGS,\"$PARAM\""
done

#Disk and memory for each executor. 
DISK="--conf spark.emr-serverless.executor.disk=256G"
MEMORY="--conf spark.executor.memory=64G"
CORES="--conf spark.executor.cores=16"

JOB=$(cat <<EOF
{ "sparkSubmit":{
     "entryPoint":"$JAR",
      "entryPointArguments":[$ENTRY_ARGS],
      "sparkSubmitParameters":"--class com.jnpersson.slacken.Slacken $MEMORY $DISK $CORES"
  }
}
EOF
)

#--flex-execution '{ "enabled": true }',

aws emr-serverless start-job-run \
  --region $REGION \
  --name "Slacken $ENTRY_ARGS" \
  --execution-role-arn $ROLE_ARN \
  --application-id $APPLICATION_ID \
  --job-driver "$JOB"
