package com.example.frauddetection.detector

import com.example.frauddetection.model.Transaction
import com.example.frauddetection.model.DeviceLocation
import org.apache.kafka.streams.state.KeyValueStore
import org.slf4j.LoggerFactory

/**
 * 사기 거래 탐지 규칙을 정의하고 적용하는 클래스입니다.
 */
class FraudDetector(
    private val deviceLocationStore: KeyValueStore<String, DeviceLocation>
) {
    private val logger = LoggerFactory.getLogger(FraudDetector::class.java)
    
    // 사기 의심 금액 임계값
    private val SUSPICIOUS_AMOUNT_THRESHOLD = 1_000_000.0
    
    // 단시간 내 다수 거래 탐지기
    private val frequentTransactionDetector = FrequentTransactionDetector()
    
    /**
     * 주어진 트랜잭션이 사기인지 검사합니다.
     *
     * @param transaction 검사할 트랜잭션
     * @return 사기 탐지 결과 (true: 사기, false: 정상)
     */
    fun isFraudulent(transaction: Transaction): Boolean {
        logger.debug("트랜잭션 검사 중: {}", transaction.id)
        
        // 실제 애플리케이션에서는 여러 규칙을 조합하여 검사
        return isAmountSuspicious(transaction) ||
               isUnusualLocation(transaction) ||
               isRiskMerchantCategory(transaction) ||
               isFrequentTransaction(transaction) ||
               isLocationMismatch(transaction)
    }
    
    /**
     * 트랜잭션 금액이 의심스러운지 확인합니다.
     */
    private fun isAmountSuspicious(transaction: Transaction): Boolean {
        if (transaction.amount > SUSPICIOUS_AMOUNT_THRESHOLD) {
            logger.info("의심스러운 금액 탐지: ${transaction.id}, 금액: ${transaction.amount}")
            return true
        }
        return false
    }
    
    /**
     * 트랜잭션 위치가 비정상적인지 확인합니다.
     * 실제 구현에서는 사용자의 일반적인 거래 위치와 비교합니다.
     */
    private fun isUnusualLocation(transaction: Transaction): Boolean {
        // 위치 정보가 없으면 의심
        if (transaction.location == null) {
            logger.info("위치 정보 없음: ${transaction.id}")
            return true
        }
        
        // 더 복잡한 위치 기반 사기 탐지 로직은 향후 구현
        return false
    }
    
    /**
     * 위험한 판매자 카테고리인지 확인합니다.
     */
    private fun isRiskMerchantCategory(transaction: Transaction): Boolean {
        val riskCategories = setOf("gambling", "crypto", "adult")
        
        if (riskCategories.contains(transaction.category.lowercase())) {
            logger.info("위험 카테고리 탐지: ${transaction.id}, 카테고리: ${transaction.category}")
            return true
        }
        return false
    }
    
    /**
     * 단시간 내 다수의 거래가 발생했는지 확인합니다.
     * 10분 이내에 10회 이상의 거래가 발생하면 의심스러운 거래로 판단합니다.
     */
    private fun isFrequentTransaction(transaction: Transaction): Boolean {
        return frequentTransactionDetector.isFrequentTransaction(transaction)
    }
    
    /**
     * 거래 위치와 마지막 디바이스 위치 간의 거리가 100KM 이상인지 확인합니다.
     */
    private fun isLocationMismatch(transaction: Transaction): Boolean {
        val deviceId = transaction.deviceId
        val lastLocation = deviceLocationStore.get(deviceId) ?: return false
        
        val distance = calculateDistance(
            transaction.location?.latitude ?: return false,
            transaction.location?.longitude ?: return false,
            lastLocation.latitude,
            lastLocation.longitude
        )
        
        if (distance > 100) { // 100KM 이상 차이
            logger.info("위치 불일치 탐지: ${transaction.id}, 거리: ${distance}KM")
            return true
        }
        return false
    }
    
    /**
     * 두 지점 간의 거리를 계산합니다 (KM 단위).
     */
    private fun calculateDistance(lat1: Double, lon1: Double, lat2: Double, lon2: Double): Double {
        val r = 6371 // 지구의 반경 (KM)
        val dLat = Math.toRadians(lat2 - lat1)
        val dLon = Math.toRadians(lon2 - lon1)
        val a = Math.sin(dLat / 2) * Math.sin(dLat / 2) +
                Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2)) *
                Math.sin(dLon / 2) * Math.sin(dLon / 2)
        val c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a))
        return r * c
    }
    
    /**
     * 리소스 정리
     */
    fun shutdown() {
        frequentTransactionDetector.shutdown()
    }
} 