FROM eclipse-temurin:17-jre
WORKDIR /app
ARG JAR_FILE=target/kafka-batch-consumer-app-*.jar
COPY ${JAR_FILE} app.jar
EXPOSE 8083
ENTRYPOINT ["java","-jar","/app/app.jar"]


