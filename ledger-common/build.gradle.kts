plugins {
    `java-library`
}

val aeronVersion: String by rootProject.extra
val sbeVersion: String by rootProject.extra
val agronaVersion: String by rootProject.extra

dependencies {
    // Agrona for efficient data structures and buffers
    api("org.agrona:agrona:$agronaVersion")
    
    // SBE for message encoding/decoding
    api("uk.co.real-logic:sbe-all:$sbeVersion")
}

// SBE code generation task
tasks.register<JavaExec>("generateSbeCodecs") {
    group = "build"
    description = "Generate SBE message codecs from schema"
    
    mainClass.set("uk.co.real_logic.sbe.SbeTool")
    classpath = configurations.compileClasspath.get()
    
    val schemaDir = file("src/main/resources/sbe")
    val outputDir = file("src/main/java")
    
    args = listOf(
        schemaDir.resolve("ledger-messages.xml").absolutePath
    )
    
    systemProperties = mapOf(
        "sbe.output.dir" to outputDir.absolutePath,
        "sbe.target.language" to "Java",
        "sbe.validation.stop.on.error" to "true",
        "sbe.xinclude.aware" to "true",
        "sbe.generate.ir" to "false"
    )
    
    inputs.dir(schemaDir)
    outputs.dir(outputDir.resolve("com/ledger/common/codec"))
}

tasks.named("compileJava") {
    dependsOn("generateSbeCodecs")
}
