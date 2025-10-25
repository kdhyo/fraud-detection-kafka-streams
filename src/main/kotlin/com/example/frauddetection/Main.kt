package com.example.frauddetection

import org.apache.kafka.streams.KafkaStreams
import org.slf4j.LoggerFactory
import java.util.Properties
import java.util.concurrent.CountDownLatch

private val logger = LoggerFactory.getLogger("Main")

fun main() {
    logger.info("사기 탐지 애플리케이션 시작 중...")
    
    val config = loadConfig()
    val topology = createTopology()
    
    val streams = KafkaStreams(topology, config)
    val latch = CountDownLatch(1)
    
    // 애플리케이션 종료 핸들러 설정
    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info("애플리케이션 종료 중...")
        // 토폴로지 리소스 정리
        FraudDetectionTopology.shutdown()
        streams.close()
        latch.countDown()
    })
    
    try {
        streams.start()
        logger.info("사기 탐지 스트림 애플리케이션이 시작되었습니다.")
        latch.await()
    } catch (e: Exception) {
        logger.error("애플리케이션 실행 중 오류 발생: ${e.message}", e)
        System.exit(1)
    }
}

/**
 * 카프카 스트림즈 토폴로지를 생성합니다.
 */
private fun createTopology() = FraudDetectionTopology.build()

/**
 * 카프카 스트림즈 설정을 로드합니다.
 */
private fun loadConfig(): Properties {
    val props = Properties()
    props["bootstrap.servers"] = "localhost:9092"
    props["application.id"] = "fraud-detection-app"
    props["default.key.serde"] = "org.apache.kafka.common.serialization.Serdes\$StringSerde"
    props["default.value.serde"] = "org.apache.kafka.common.serialization.Serdes\$StringSerde"
    
    // 상태 저장 설정
    props["state.dir"] = "./kafka-streams-state"
    
    return props
}
