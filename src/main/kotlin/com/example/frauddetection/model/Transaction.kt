package com.example.frauddetection.model

import kotlinx.serialization.Serializable
import java.time.Instant

/**
 * 금융 거래 정보를 나타내는 데이터 클래스입니다.
 */
@Serializable
data class Transaction(
    val id: String,
    val accountId: String,
    val amount: Double,
    val currency: String = "KRW",
    val timestamp: Long = Instant.now().toEpochMilli(),
    val merchantId: String,
    val merchantName: String,
    val category: String,
    val ipAddress: String? = null,
    val deviceId: String? = null,
    val location: GeoLocation? = null
)

/**
 * 지리적 위치 정보를 나타내는 데이터 클래스입니다.
 */
@Serializable
data class GeoLocation(
    val latitude: Double,
    val longitude: Double,
    val country: String? = null,
    val city: String? = null
) 