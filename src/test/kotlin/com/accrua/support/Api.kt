package com.accrua.support

import com.fasterxml.jackson.databind.JsonNode
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.test.web.reactive.server.WebTestClient

/** Thin JSON helper around WebTestClient that authenticates every call with a bearer token. */
class Api(private val client: WebTestClient, private val token: String?) {

    fun get(path: String, expected: HttpStatus = HttpStatus.OK): JsonNode =
        client.get().uri(path)
            .headers { if (token != null) it.setBearerAuth(token) }
            .exchange()
            .expectStatus().isEqualTo(expected)
            .expectBody(JsonNode::class.java).returnResult().responseBody!!

    fun post(path: String, body: Any? = null, expected: HttpStatus = HttpStatus.OK): JsonNode {
        val spec = client.post().uri(path)
            .headers { if (token != null) it.setBearerAuth(token) }
            .contentType(MediaType.APPLICATION_JSON)
        val request = if (body != null) spec.bodyValue(body) else spec
        return request.exchange()
            .expectStatus().isEqualTo(expected)
            .expectBody(JsonNode::class.java).returnResult().responseBody
            ?: com.fasterxml.jackson.databind.node.NullNode.instance
    }

    fun put(path: String, body: Any, expected: HttpStatus = HttpStatus.OK): JsonNode =
        client.put().uri(path)
            .headers { if (token != null) it.setBearerAuth(token) }
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(body)
            .exchange()
            .expectStatus().isEqualTo(expected)
            .expectBody(JsonNode::class.java).returnResult().responseBody!!

    fun delete(path: String, expected: HttpStatus = HttpStatus.NO_CONTENT) {
        client.delete().uri(path)
            .headers { if (token != null) it.setBearerAuth(token) }
            .exchange()
            .expectStatus().isEqualTo(expected)
    }

    /** Raw status of a request, for authorization tests. */
    fun status(method: String, path: String, body: Any? = null): HttpStatus {
        val spec = client.method(org.springframework.http.HttpMethod.valueOf(method)).uri(path)
            .headers { if (token != null) it.setBearerAuth(token) }
            .contentType(MediaType.APPLICATION_JSON)
        val result = (if (body != null) spec.bodyValue(body) else spec).exchange().returnResult(String::class.java)
        return HttpStatus.valueOf(result.status.value())
    }
}
