plugins {
    java
    application
}

val aeronVersion: String by rootProject.extra
val agronaVersion: String by rootProject.extra

dependencies {
    implementation(project(":ledger-common"))
    
    // Aeron Cluster client
    implementation("io.aeron:aeron-cluster:$aeronVersion")
    implementation("io.aeron:aeron-driver:$aeronVersion")
    implementation("org.agrona:agrona:$agronaVersion")
    
    // Logging
    implementation("org.slf4j:slf4j-api:2.0.9")
    runtimeOnly("ch.qos.logback:logback-classic:1.4.14")
}

application {
    mainClass.set("com.ledger.client.LedgerClientDemo")
}

tasks.named<JavaExec>("run") {
    jvmArgs = listOf(
        "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED"
    )
}
