FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
COPY src src
RUN mvn -B clean verify
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/target/kafka-upi-lab-1.0.0.jar app.jar
USER 10001
ENTRYPOINT ["java","-jar","app.jar"]
