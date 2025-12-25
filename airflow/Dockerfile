FROM apache/airflow:3.1.0

# Устанавливаем Python-библиотеки
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

USER root

# Устанавливаем Java для Spark и утилиты для AWS CLI
RUN apt-get update && \
    apt-get install -y openjdk-17-jdk curl unzip less groff wget && \
    rm -rf /var/lib/apt/lists/*

# Устанавливаем AWS CLI v2
RUN curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o "awscliv2.zip" && \
    unzip awscliv2.zip && \
    ./aws/install && \
    rm -rf awscliv2.zip aws

# Настраиваем переменные окружения для Java
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Создаем папку для Spark JAR и копируем туда зависимости
RUN mkdir -p /opt/spark/jars
RUN wget -O /opt/spark/jars/hadoop-aws-3.3.6.jar https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.6/hadoop-aws-3.3.6.jar && \
    wget -O /opt/spark/jars/aws-java-sdk-bundle-1.12.568.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.568/aws-java-sdk-bundle-1.12.568.jar

# Настройка Spark для автоматического подхвата JAR при старте
RUN mkdir -p /opt/spark/conf
RUN echo "spark.jars /opt/spark/jars/hadoop-aws-3.3.6.jar,/opt/spark/jars/aws-java-sdk-bundle-1.12.568.jar" >> /opt/spark/conf/spark-defaults.conf

USER airflow


