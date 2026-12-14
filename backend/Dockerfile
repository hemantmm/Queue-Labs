FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY backend/pom.xml backend/pom.xml
COPY backend/src backend/src
COPY examples examples
WORKDIR /src/backend
RUN mvn -B -DskipTests package

FROM eclipse-temurin:21-jre-jammy
RUN apt-get update \
    && apt-get install -y --no-install-recommends bash coreutils ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /src/backend/target/minikestra.jar /app/minikestra.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/minikestra.jar"]
