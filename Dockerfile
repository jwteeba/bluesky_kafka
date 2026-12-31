FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
RUN mvn -B dependency:go-offline -q
COPY src ./src
RUN mvn -B -DskipTests -Pproduction package
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/target/streaming-1.0.0.jar app.jar
ENTRYPOINT ["java","-jar","/app/app.jar"]