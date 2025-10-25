package com.example.frauddetection

import com.example.frauddetection.detector.FraudDetector
import com.example.frauddetection.model.Transaction
import com.example.frauddetection.model.DeviceLocation
import com.example.frauddetection.serde.JsonSerde
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.Produced
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.state.Stores
import org.slf4j.LoggerFactory

/**
 * 사기 탐지를 위한 카프카 스트림즈 토폴로지를 구성하는 클래스입니다.
 */
object FraudDetectionTopology {
    private val logger = LoggerFactory.getLogger(FraudDetectionTopology::class.java)
    private val json = Json { ignoreUnknownKeys = true }
    
    // 토픽 이름 정의
    private const val TRANSACTIONS_TOPIC = "transactions"
    private const val FRAUD_ALERTS_TOPIC = "fraud-alerts"
    
    // 디바이스 위치 정보를 저장할 상태 저장소 이름
    private val DEVICE_LOCATION_STORE = "device-location-store"
    
    /**
     * 카프카 스트림즈 토폴로지를 구성하고 반환합니다.
     */
    fun build(): Topology {
        val builder = StreamsBuilder()
        
        // 디바이스 위치 정보를 저장할 상태 저장소 생성
        val deviceLocationStore = Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(DEVICE_LOCATION_STORE),
            Serdes.String(),
            JsonSerde(DeviceLocation::class.java)
        ).build()
        
        // FraudDetector 인스턴스 생성
        val fraudDetector = FraudDetector(deviceLocationStore)
        
        // 트랜잭션 데이터 처리 및 사기 탐지 로직 적용
        val fraudAlerts = builder.stream(
            TRANSACTIONS_TOPIC,
            Consumed.with(Serdes.String(), JsonSerde(Transaction::class.java))
        )
            .filter { _, transaction ->
                val isFraudulent = fraudDetector.isFraudulent(transaction)
                if (isFraudulent) {
                    logger.info("사기 거래 탐지: ${transaction.id}")
                }
                isFraudulent
            }
        
        // 사기 경고를 출력 토픽으로 전송
        fraudAlerts.to(
            FRAUD_ALERTS_TOPIC,
            Produced.with(Serdes.String(), JsonSerde(Transaction::class.java))
        )
        
        logger.info("사기 탐지 토폴로지 구성 완료")
        return builder.build()
    }
    
    /**
     * 토폴로지의 리소스를 정리합니다.
     */
    fun shutdown() {
        // FraudDetector 인스턴스의 shutdown 메서드를 호출하여 리소스 정리
        // 이 부분은 FraudDetector 클래스에서 제공하는 메서드를 호출해야 합니다.
        // 현재 코드에서는 이 부분을 구현하지 않았습니다.
    }
} 
