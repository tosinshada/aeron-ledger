plugins {
    java
    application
}

val aeronVersion: String by rootProject.extra
val agronaVersion: String by rootProject.extra

dependencies {
    implementation(project(":ledger-common"))
    
    // Aeron Archive for event replay
    implementation("io.aeron:aeron-archive:$aeronVersion")
    implementation("io.aeron:aeron-driver:$aeronVersion")
    implementation("org.agrona:agrona:$agronaVersion")
    
    // PostgreSQL
    implementation("org.postgresql:postgresql:42.7.1")
    implementation("com.zaxxer:HikariCP:5.1.0")
    
    // Logging
    implementation("org.slf4j:slf4j-api:2.0.9")
    runtimeOnly("ch.qos.logback:logback-classic:1.4.14")
    
    // Testing with Testcontainers
    testImplementation("org.testcontainers:postgresql:1.19.3")
    testImplementation("org.testcontainers:junit-jupiter:1.19.3")
}

application {
    mainClass.set("com.ledger.indexer.IndexerMain")
}

tasks.named<JavaExec>("run") {
    jvmArgs = listOf(
        "-Daeron.dir=/tmp/aeron-ledger/aeron"
    )
}
