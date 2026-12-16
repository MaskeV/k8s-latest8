package com.apmosys.kubernetes.config.interceptor;

import com.apmosys.kubernetes.util.CustomException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import java.io.IOException;
import java.text.ParseException;
import java.text.SimpleDateFormat;

@Component
public class GlobalRequestInterceptor implements HandlerInterceptor {

    private static final Logger logger = LoggerFactory.getLogger(GlobalRequestInterceptor.class);

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws IOException {
        SimpleDateFormat sf = new SimpleDateFormat("yyyyMMddHHmm");
        sf.setLenient(false); // Prevents invalid dates like 202613459999 from parsing

        String st = request.getParameter("st");
        String et = request.getParameter("et");

        if (st != null && et != null) {
            try {
                double startTimeBucket = Double.parseDouble(st);
                double endTimeBucket = Double.parseDouble(et);

                if (st.length() != et.length() || st.length() != 12) {
                    throw new CustomException(CustomException.INVALID_DATETIME_FORMAT);
                }
                if (startTimeBucket > endTimeBucket) {
                    throw new CustomException(CustomException.RANGE_CHECK_EXCEPTION);
                }
                sf.parse(st);
                sf.parse(et);
            } catch (NumberFormatException | ParseException e) {
                throw new CustomException(CustomException.INVALID_DATETIME_FORMAT);
            }
        }

        request.setAttribute("start_time", System.currentTimeMillis());
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) {
        Object startTimeAttr = request.getAttribute("start_time");
        long duration = (startTimeAttr instanceof Long)
                ? System.currentTimeMillis() - (Long) startTimeAttr
                : 0L;

        String api = request.getRequestURI();
        String method = request.getMethod();
        int status = response.getStatus();
        String clientIp = getClientIp(request);

        logger.info("API: {}, Method: {}, Status: {}, Time: {} ms, ClientIP: {}",
                api, method, status, duration, clientIp);
    }

    private String getClientIp(HttpServletRequest request) {
        String[] headers = {
                "X-Forwarded-For",
                "X-Real-IP",
                "Proxy-Client-IP",
                "WL-Proxy-Client-IP"
        };

        for (String header : headers) {
            String ip = request.getHeader(header);
            if (ip != null && !ip.isEmpty() && !"unknown".equalsIgnoreCase(ip)) {
                // X-Forwarded-For can contain a comma-separated list; the first is the original client
                return ip.split(",")[0].trim();
            }
        }
        return request.getRemoteAddr();
    }
}
