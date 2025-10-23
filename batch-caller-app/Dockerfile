FROM eclipse-temurin:17-jre
WORKDIR /app
ARG JAR_FILE=target/batch-caller-app-*.jar
COPY ${JAR_FILE} app.jar
ENTRYPOINT ["java","-jar","/app/app.jar"]


