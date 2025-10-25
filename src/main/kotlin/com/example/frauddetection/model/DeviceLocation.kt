package com.example.frauddetection.model

import kotlinx.serialization.Serializable

/**
 * 디바이스의 위치 정보를 나타내는 데이터 클래스입니다.
 */
@Serializable
data class DeviceLocation(
    val deviceId: String,
    val latitude: Double,
    val longitude: Double,
    val timestamp: Long
) 