package com.evpnc.invoicing.api;

import java.net.URI;

/**
 * RFC 9457 Problem Details payload for application/problem+json error responses.
 */
public record ProblemDetailsResponse(
    URI type,
    String title,
    int status,
    String code,
    String detail,
    String instance,
    String requestId
) {}
