# Dockerfile
FROM apache/spark:3.5.1

RUN mkdir -p $SPARK_HOME/jars && \
    curl -L -o $SPARK_HOME/jars/hadoop-aws-3.3.6.jar https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.6/hadoop-aws-3.3.6.jar && \
    curl -L -o $SPARK_HOME/jars/aws-java-sdk-bundle-1.12.568.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.568/aws-java-sdk-bundle-1.12.568.jar

ENV SPARK_CLASSPATH=/opt/spark/jars/*