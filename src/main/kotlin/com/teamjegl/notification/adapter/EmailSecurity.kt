package com.teamjegl.notification.adapter

import jakarta.servlet.DispatcherType
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpMethod
import org.springframework.http.MediaType
import org.springframework.security.authorization.AuthorizationDecision
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.springframework.security.config.http.SessionCreationPolicy
import org.springframework.security.core.context.SecurityContextHolder
import org.springframework.security.oauth2.core.OAuth2Error
import org.springframework.security.oauth2.core.OAuth2TokenValidator
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.security.oauth2.jwt.JwtIssuerValidator
import org.springframework.security.oauth2.jwt.JwtTypeValidator
import org.springframework.security.oauth2.jwt.JwtValidators
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken
import org.springframework.security.web.AuthenticationEntryPoint
import org.springframework.security.web.SecurityFilterChain
import org.springframework.security.web.access.AccessDeniedHandler
import org.springframework.security.web.util.matcher.RequestMatcher
import tools.jackson.databind.json.JsonMapper
import java.time.Instant

@Configuration(proxyBeanMethods = false)
class EmailSecurity {
    @Bean
    fun decoder(
        @Value("\${notification.jwt.issuer}") issuer: String,
        @Value("\${notification.jwt.jwks}") jwks: String,
    ): JwtDecoder {
        val decoder =
            NimbusJwtDecoder
                .withJwkSetUri(jwks)
                .jwsAlgorithm(SignatureAlgorithm.RS256)
                .validateType(false)
                .build()
        val claims =
            OAuth2TokenValidator<Jwt> { jwt ->
                if (validClaims(jwt)) {
                    OAuth2TokenValidatorResult.success()
                } else {
                    OAuth2TokenValidatorResult.failure(OAuth2Error("invalid_token"))
                }
            }
        val types = JwtTypeValidator("JWT", "at+jwt", "application/at+jwt").apply { setAllowEmpty(true) }
        decoder.setJwtValidator(JwtValidators.createDefaultWithValidators(JwtIssuerValidator(issuer), types, claims))
        return decoder
    }

    private fun validClaims(jwt: Jwt): Boolean {
        val issuedAt = jwt.issuedAt ?: return false
        return jwt.expiresAt != null &&
            !issuedAt.isAfter(Instant.now().plusSeconds(60)) &&
            !jwt.id.isNullOrBlank() &&
            !jwt.headers["kid"]?.toString().isNullOrBlank() &&
            "notification-service" in jwt.audience.orEmpty()
    }

    @Bean
    fun emailSecurityFilter(
        http: HttpSecurity,
        mapper: JsonMapper,
        @Value("\${notification.jwt.client-id}") clientId: String,
    ): SecurityFilterChain {
        val entryPoint =
            AuthenticationEntryPoint { request, response, _ ->
                val missingToken = request.getHeader(HttpHeaders.AUTHORIZATION) == null
                val bearer = if (missingToken) "Bearer" else "Bearer error=\"invalid_token\""
                response.setHeader(HttpHeaders.WWW_AUTHENTICATE, bearer)
                writeProblem(mapper, request, response, ApiProblem.UNAUTHENTICATED)
            }
        val denied =
            AccessDeniedHandler { request, response, _ ->
                val auth = SecurityContextHolder.getContext().authentication
                val scope = requiredScope(request)
                val missingScope = auth is JwtAuthenticationToken && scope != null && !hasScope(auth.token, scope)
                if (missingScope) {
                    val challenge = "Bearer error=\"insufficient_scope\", scope=\"$scope\""
                    response.setHeader(HttpHeaders.WWW_AUTHENTICATE, challenge)
                }
                val problem = if (missingScope) ApiProblem.SCOPE else ApiProblem.FORBIDDEN
                writeProblem(mapper, request, response, problem)
            }
        val streamDispatch =
            RequestMatcher {
                it.dispatcherType == DispatcherType.ASYNC && it.servletPath == NOTIFICATION_STREAM
            }
        http
            .csrf { it.disable() }
            .sessionManagement { it.sessionCreationPolicy(SessionCreationPolicy.STATELESS) }
            .authorizeHttpRequests {
                it
                    .requestMatchers(streamDispatch)
                    .permitAll()
                    .requestMatchers(HttpMethod.GET, NOTIFICATIONS, "$NOTIFICATIONS/unread-count", NOTIFICATION_STREAM)
                    .access { authentication, _ ->
                        userAccess(authentication.get() as? JwtAuthenticationToken, READ_SCOPE)
                    }.requestMatchers(HttpMethod.PATCH, "$NOTIFICATIONS/{notificationId}")
                    .access { authentication, _ ->
                        userAccess(authentication.get() as? JwtAuthenticationToken, WRITE_SCOPE)
                    }.requestMatchers(HttpMethod.POST, "/api/v1/emails")
                    .access { authentication, _ ->
                        val auth = authentication.get() as? JwtAuthenticationToken
                        val allowed = auth != null && hasScope(auth.token, SCOPE) && serviceClient(auth.token, clientId)
                        AuthorizationDecision(allowed)
                    }.anyRequest()
                    .denyAll()
            }.exceptionHandling { it.authenticationEntryPoint(entryPoint).accessDeniedHandler(denied) }
            .oauth2ResourceServer { it.authenticationEntryPoint(entryPoint).accessDeniedHandler(denied).jwt {} }
        return http.build()
    }

    private fun serviceClient(
        jwt: Jwt,
        clientId: String,
    ): Boolean {
        val isClient = jwt.subject == clientId && jwt.claims["client_id"] == clientId
        return isClient && userClaims.none(jwt.claims::containsKey)
    }

    private fun hasScope(
        jwt: Jwt,
        scope: String,
    ): Boolean = (jwt.claims["scope"] as? String)?.split(' ')?.contains(scope) == true

    private fun userAccess(
        auth: JwtAuthenticationToken?,
        scope: String,
    ): AuthorizationDecision {
        val jwt = auth?.token ?: return AuthorizationDecision(false)
        val subject = jwt.subject.orEmpty()
        val client = jwt.claims["client_id"] as? String
        return AuthorizationDecision(
            uuidV7.matches(subject) && !client.isNullOrBlank() && subject != client && hasScope(jwt, scope),
        )
    }

    private fun requiredScope(request: HttpServletRequest): String? {
        val path = request.servletPath
        val readPath = path in setOf(NOTIFICATIONS, "$NOTIFICATIONS/unread-count", NOTIFICATION_STREAM)
        return when {
            request.method == "POST" && path == "/api/v1/emails" -> SCOPE
            request.method == "PATCH" && path.startsWith("$NOTIFICATIONS/") -> WRITE_SCOPE
            request.method == "GET" && readPath -> READ_SCOPE
            else -> null
        }
    }

    private fun writeProblem(
        mapper: JsonMapper,
        request: HttpServletRequest,
        response: HttpServletResponse,
        problem: ApiProblem,
    ) {
        response.status = problem.status
        response.contentType = MediaType.APPLICATION_PROBLEM_JSON_VALUE
        mapper.writeValue(response.outputStream, problem.body(request))
    }

    private companion object {
        const val READ_SCOPE = "notification:read"
        const val WRITE_SCOPE = "notification:write"
        const val SCOPE = "notification.email:send"
        val userClaims = setOf("roles", "sid", "auth_time", "amr", "acr")
    }
}
