package com.apmosys.kubernetes.config.orchestrator;


import com.apmosys.kubernetes.util.CustomException;
import com.apmosys.kubernetes.util.ServiceResponse;
import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.servlet.resource.NoResourceFoundException;

@ControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    @ExceptionHandler(CustomException.class)
    public ResponseEntity<ServiceResponse> handleCustomException(CustomException exception, HttpServletRequest request){
        ServiceResponse response=new ServiceResponse();
        HttpStatus status=HttpStatus.INTERNAL_SERVER_ERROR;
        String message=exception.getMessage();
        if(message.equals(CustomException.RANGE_CHECK_EXCEPTION) || message.equals(CustomException.INVALID_DATETIME_FORMAT)){
            status=HttpStatus.BAD_REQUEST;
        }
        response.setServiceError(ServiceResponse.SOMETHING_WENT_WRONG);
        response.setServiceStatus(ServiceResponse.STATUS_FAIL);
        response.setServiceResponse(exception.getMessage());
        return ResponseEntity
                .status(status)
                .body(response);
    }

    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ServiceResponse> handleNoResourceFoundException(NoResourceFoundException exception, HttpServletRequest request) {
        ServiceResponse response=new ServiceResponse();
        response.setServiceError(ServiceResponse.DATA_NOT_FOUND);
        response.setServiceStatus(ServiceResponse.STATUS_FAIL);
        response.setServiceResponse(exception.getMessage());
        return ResponseEntity
                .status(HttpStatus.NOT_FOUND)
                .body(response);
    }

    @ExceptionHandler(MissingServletRequestParameterException.class)
    public ResponseEntity<ServiceResponse> handleMissingServletRequestParameterException(MissingServletRequestParameterException exception, HttpServletRequest request) {
        ServiceResponse response=new ServiceResponse();
        response.setServiceError(ServiceResponse.BAD_REQUEST);
        response.setServiceStatus(ServiceResponse.STATUS_FAIL);
        response.setServiceResponse(exception.getMessage());
        return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(response);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ServiceResponse> handleIllegalArgumentException(IllegalArgumentException exception, HttpServletRequest request) {
        ServiceResponse response=new ServiceResponse();
        response.setServiceError(ServiceResponse.BAD_REQUEST);
        response.setServiceStatus(ServiceResponse.STATUS_FAIL);
        response.setServiceResponse(exception.getMessage());
        return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(response);
    }



    @ExceptionHandler({ Exception.class })
    public ResponseEntity<?> handleGlobalException(Exception exception, HttpServletRequest request) {
        log.error("Exception caught globally: {} at path: {}", exception.getMessage(), request.getRequestURI(), exception);
        ServiceResponse response=new ServiceResponse();
        response.setServiceError(exception.getMessage());
        response.setServiceStatus(ServiceResponse.STATUS_FAIL);
        response.setServiceResponse(ServiceResponse.SOMETHING_WENT_WRONG);
        return ResponseEntity
                .status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(response);
    }
}
