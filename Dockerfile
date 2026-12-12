FROM node:22-alpine AS studio-build
WORKDIR /workspace/studio
COPY studio/package.json studio/package-lock.json ./
RUN npm ci
COPY studio/ ./
RUN npm run build

FROM maven:3.9-eclipse-temurin-21 AS java-build
WORKDIR /workspace
COPY . .
RUN mkdir -p src/main/resources/static/studio
COPY --from=studio-build /workspace/studio/dist/ src/main/resources/static/studio/
RUN mvn -B clean package -DskipTests

FROM eclipse-temurin:21-jre-alpine AS runtime
WORKDIR /app
COPY --from=java-build /workspace/target/veloce-cache-1.0.0.jar /app/veloce-cache.jar
EXPOSE 6379 8080
ENTRYPOINT ["java", "--enable-preview", "--enable-native-access=ALL-UNNAMED", "--add-modules", "jdk.incubator.vector", "-jar", "/app/veloce-cache.jar"]
CMD ["--port", "6379"]
