package com.example.frauddetection.detector

import com.example.frauddetection.model.Transaction
import org.slf4j.LoggerFactory
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * 특정 계정에 대해 단시간 내 다수의 거래가 발생하는 경우를 탐지하는 클래스입니다.
 */
class FrequentTransactionDetector {
    private val logger = LoggerFactory.getLogger(FrequentTransactionDetector::class.java)
    
    // 설정값: 10분(600초) 이내에 10회 이상의 거래가 발생하면 이상 탐지
    private val WINDOW_SIZE_MINUTES = 10
    private val THRESHOLD_COUNT = 10
    
    // 계정별 거래 내역을 저장하는 맵
    private val transactionsByAccount = ConcurrentHashMap<String, MutableList<Long>>()
    
    // 오래된 데이터 정리를 위한 스케줄러
    private val cleanupScheduler = Executors.newSingleThreadScheduledExecutor()
    
    init {
        // 1분마다 오래된 트랜잭션 데이터 정리
        cleanupScheduler.scheduleAtFixedRate(
            this::cleanupOldTransactions,
            1,
            1,
            TimeUnit.MINUTES
        )
    }
    
    /**
     * 트랜잭션을 검사하여 단시간 내 다수 거래 여부를 확인합니다.
     *
     * @param transaction 검사할 트랜잭션
     * @return 이상 탐지 결과 (true: 이상 탐지, false: 정상)
     */
    fun isFrequentTransaction(transaction: Transaction): Boolean {
        val accountId = transaction.accountId
        val timestamp = transaction.timestamp
        
        // 계정에 대한 트랜잭션 목록 가져오기 (없으면 새로 생성)
        val accountTransactions = transactionsByAccount.computeIfAbsent(accountId) { mutableListOf() }
        
        // 현재 트랜잭션 추가
        accountTransactions.add(timestamp)
        
        // 10분(600초) 이내의 트랜잭션 수 계산
        val cutoffTime = timestamp - Duration.ofMinutes(WINDOW_SIZE_MINUTES.toLong()).toMillis()
        val recentTransactionsCount = accountTransactions.count { it >= cutoffTime }
        
        // 임계값 이상인 경우 이상 탐지
        if (recentTransactionsCount >= THRESHOLD_COUNT) {
            logger.info("단시간 내 다수 거래 탐지: 계정 ID: ${accountId}, ${WINDOW_SIZE_MINUTES}분 내 ${recentTransactionsCount}회 거래 발생")
            return true
        }
        
        return false
    }
    
    /**
     * 오래된 트랜잭션 데이터를 정리합니다.
     */
    private fun cleanupOldTransactions() {
        val now = Instant.now().toEpochMilli()
        val cutoffTime = now - Duration.ofMinutes((WINDOW_SIZE_MINUTES * 2).toLong()).toMillis()
        
        transactionsByAccount.forEach { (accountId, transactions) ->
            // 기준 시간보다 오래된 트랜잭션 제거
            val originalSize = transactions.size
            transactions.removeIf { it < cutoffTime }
            
            val removedCount = originalSize - transactions.size
            if (removedCount > 0) {
                logger.debug("계정 $accountId 에 대해 ${removedCount}개의 오래된 트랜잭션 데이터 정리")
            }
            
            // 트랜잭션이 없는 계정은 맵에서 제거
            if (transactions.isEmpty()) {
                transactionsByAccount.remove(accountId)
                logger.debug("빈 계정 $accountId 데이터 정리")
            }
        }
    }
    
    /**
     * 리소스 정리
     */
    fun shutdown() {
        cleanupScheduler.shutdown()
        try {
            if (!cleanupScheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                cleanupScheduler.shutdownNow()
            }
        } catch (e: InterruptedException) {
            cleanupScheduler.shutdownNow()
            Thread.currentThread().interrupt()
        }
    }
} 
