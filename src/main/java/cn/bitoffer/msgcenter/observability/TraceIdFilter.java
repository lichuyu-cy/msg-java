package cn.bitoffer.msgcenter.observability;

import org.apache.commons.lang3.StringUtils;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import javax.servlet.FilterChain;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;

/**
 * HTTP 全链路 TraceId 拦截器：自动承接或生成 X-Trace-Id，写入 MDC 并透传给响应头
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class TraceIdFilter extends OncePerRequestFilter {

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String traceId = request.getHeader(TraceIdContext.HEADER_TRACE_ID);
        if (StringUtils.isBlank(traceId)) {
            traceId = request.getHeader(TraceIdContext.HEADER_ALT_TRACE_ID);
        }
        if (StringUtils.isBlank(traceId)) {
            traceId = TraceIdContext.newTraceId();
        }
        TraceIdContext.set(traceId);
        response.setHeader(TraceIdContext.HEADER_TRACE_ID, traceId);
        try {
            filterChain.doFilter(request, response);
        } finally {
            TraceIdContext.clear();
        }
    }
}
