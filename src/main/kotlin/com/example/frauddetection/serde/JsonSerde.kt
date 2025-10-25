package com.example.frauddetection.serde

import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.serializer
import org.apache.kafka.common.serialization.Deserializer
import org.apache.kafka.common.serialization.Serde
import org.apache.kafka.common.serialization.Serializer

/**
 * Kotlinx Serialization을 사용하여 Kafka 메시지를 직렬화/역직렬화하는 Serde 클래스입니다.
 */
@OptIn(ExperimentalSerializationApi::class)
class JsonSerde<T : Any>(private val clazz: Class<T>) : Serde<T> {
    
    private val json = Json { ignoreUnknownKeys = true }
    
    @Suppress("UNCHECKED_CAST")
    private val serializer = json.serializersModule.serializer(clazz.kotlin) as KSerializer<T>
    
    override fun serializer(): Serializer<T> = JsonSerializer(serializer, json)
    
    override fun deserializer(): Deserializer<T> = JsonDeserializer(serializer, json)
    
    override fun configure(configs: MutableMap<String, *>?, isKey: Boolean) {
        // 추가 설정이 필요한 경우 구현
    }
    
    override fun close() {
        // 리소스 정리가 필요한 경우 구현
    }
}

/**
 * Kotlin 객체를 JSON 문자열로 직렬화하는 Serializer 클래스입니다.
 */
class JsonSerializer<T>(
    private val serializer: KSerializer<T>,
    private val json: Json
) : Serializer<T> {
    
    override fun serialize(topic: String, data: T?): ByteArray? {
        if (data == null) return null
        
        return json.encodeToString(serializer, data).toByteArray()
    }
}

/**
 * JSON 문자열을 Kotlin 객체로 역직렬화하는 Deserializer 클래스입니다.
 */
class JsonDeserializer<T>(
    private val serializer: KSerializer<T>,
    private val json: Json
) : Deserializer<T> {
    
    override fun deserialize(topic: String, data: ByteArray?): T? {
        if (data == null) return null
        
        return json.decodeFromString(serializer, String(data))
    }
} 