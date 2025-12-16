plugins {
    java
    application
}

val aeronVersion: String by rootProject.extra
val agronaVersion: String by rootProject.extra

dependencies {
    implementation(project(":ledger-common"))
    
    // Aeron Cluster for replicated state machine
    implementation("io.aeron:aeron-cluster:$aeronVersion")
    implementation("io.aeron:aeron-archive:$aeronVersion")
    implementation("io.aeron:aeron-driver:$aeronVersion")
    implementation("org.agrona:agrona:$agronaVersion")
    
    // Logging
    implementation("org.slf4j:slf4j-api:2.0.9")
    runtimeOnly("ch.qos.logback:logback-classic:1.4.14")
}

application {
    mainClass.set("com.ledger.cluster.ClusterNode")
}

tasks.named<JavaExec>("run") {
    jvmArgs = listOf(
        "-Daeron.dir=/tmp/aeron-ledger",
        "-Daeron.archive.dir=/tmp/aeron-ledger-archive",
        "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED"
    )
}
