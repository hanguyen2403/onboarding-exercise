#FROM openjdk:21-jdk
#VOLUME /tmp
#ARG JAR_FILE=target/*.jar
#COPY ${JAR_FILE} app.jar
#COPY src/main/resources/db/changelog /usr/app/db/changelog
#ENTRYPOINT ["java", "-jar", "/app.jar"]
FROM openjdk:21-jdk
WORKDIR /app
RUN mkdir -p /app/logs
ARG JAR_FILE=target/*.jar
COPY ${JAR_FILE} /app/app.jar
ENTRYPOINT ["java","-Dlogging.config=classpath:logback-spring.xml","-jar","/app/app.jar"]
