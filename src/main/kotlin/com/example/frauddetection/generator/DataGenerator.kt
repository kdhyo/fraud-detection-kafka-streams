package com.example.frauddetection.generator

import com.example.frauddetection.model.GeoLocation
import com.example.frauddetection.model.Transaction
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory
import java.util.*
import java.util.concurrent.TimeUnit
import kotlin.random.Random

/**
 * 테스트 목적의 트랜잭션 데이터를 생성하여 Kafka 토픽으로 전송하는 클래스입니다.
 */
object DataGenerator {
    private val logger = LoggerFactory.getLogger(DataGenerator::class.java)
    private val json = Json { prettyPrint = false }
    
    private const val TRANSACTION_TOPIC = "transactions"
    private const val BOOTSTRAP_SERVERS = "localhost:9092"
    
    // 테스트용 계정 ID 목록
    private val accountIds = listOf(
        "A1001", "A1002", "A1003", "A1004", "A1005",
        "A1006", "A1007", "A1008", "A1009", "A1010"
    )
    
    // 테스트용 판매자 정보
    private val merchants = listOf(
        Pair("M001", "슈퍼마켓") to "retail",
        Pair("M002", "카페") to "food",
        Pair("M003", "주유소") to "fuel",
        Pair("M004", "온라인쇼핑") to "shopping",
        Pair("M005", "항공사") to "travel",
        Pair("M006", "호텔") to "travel",
        Pair("M007", "병원") to "healthcare",
        Pair("M008", "도서관") to "education",
        Pair("M009", "도박사이트") to "gambling",
        Pair("M010", "암호화폐거래소") to "crypto"
    )
    
    // 테스트용 위치 정보
    private val locations = listOf(
        GeoLocation(37.5665, 126.9780, "대한민국", "서울"),
        GeoLocation(35.1796, 129.0756, "대한민국", "부산"),
        GeoLocation(37.4563, 126.7052, "대한민국", "인천"),
        GeoLocation(35.8714, 128.6014, "대한민국", "대구"),
        GeoLocation(36.3504, 127.3845, "대한민국", "대전")
    )
    
    // 테스트용 디바이스 ID
    private val deviceIds = listOf(
        "D1001", "D1002", "D1003", "D1004", "D1005"
    )
    
    /**
     * 메인 메서드. 데이터 생성 및 전송을 시작합니다.
     */
    @JvmStatic
    fun main(args: Array<String>) {
        logger.info("테스트 데이터 생성기 시작 중...")
        
        val producer = createProducer()
        
        try {
            // 100개의 트랜잭션 생성 및 전송
            repeat(100) {
                val transaction = generateRandomTransaction()
                sendTransaction(producer, transaction)
                
                // 트랜잭션 간 0.5~2초 간격으로 대기
                val sleepTime = Random.nextLong(500, 2000)
                TimeUnit.MILLISECONDS.sleep(sleepTime)
            }
        } catch (e: Exception) {
            logger.error("데이터 생성 중 오류 발생: ${e.message}", e)
        } finally {
            producer.close()
            logger.info("테스트 데이터 생성기 종료")
        }
    }
    
    /**
     * 카프카 프로듀서를 생성합니다.
     */
    private fun createProducer(): KafkaProducer<String, String> {
        val config = Properties().apply {
            put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS)
            put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            put(ProducerConfig.ACKS_CONFIG, "all")
        }
        
        return KafkaProducer(config)
    }
    
    /**
     * 랜덤 트랜잭션을 생성합니다.
     */
    private fun generateRandomTransaction(): Transaction {
        val id = UUID.randomUUID().toString()
        val accountId = accountIds.random()
        
        val merchantInfo = merchants.random()
        val merchantId = merchantInfo.first.first
        val merchantName = merchantInfo.first.second
        val category = merchantInfo.second
        
        // 금액은 대부분 일반적인 범위에 있지만, 가끔 매우 큰 금액(사기 의심)이 생성됨
        val isSuspiciousAmount = Random.nextInt(100) < 5 // 5% 확률로 의심스러운 금액
        val amount = if (isSuspiciousAmount) {
            Random.nextDouble(1_000_000.0, 10_000_000.0)
        } else {
            Random.nextDouble(1000.0, 100_000.0)
        }
        
        // 가끔 위치 정보가 누락되는 경우 (사기 의심 요소)
        val location = if (Random.nextInt(100) < 10) null else locations.random()
        
        return Transaction(
            id = id,
            accountId = accountId,
            amount = amount,
            merchantId = merchantId,
            merchantName = merchantName, 
            category = category,
            deviceId = deviceIds.random(),
            ipAddress = "192.168.${Random.nextInt(1, 255)}.${Random.nextInt(1, 255)}",
            location = location
        )
    }
    
    /**
     * 생성된 트랜잭션을 카프카 토픽으로 전송합니다.
     */
    private fun sendTransaction(producer: KafkaProducer<String, String>, transaction: Transaction) {
        val json = json.encodeToString(transaction)
        val record = ProducerRecord(TRANSACTION_TOPIC, transaction.id, json)
        
        producer.send(record) { metadata, exception ->
            if (exception != null) {
                logger.error("트랜잭션 전송 실패: ${transaction.id}", exception)
            } else {
                logger.info("트랜잭션 전송 성공: ${transaction.id}, 토픽: ${metadata.topic()}, 파티션: ${metadata.partition()}")
            }
        }
    }
} 