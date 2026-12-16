package com.apmosys.kubernetes.util;


import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.FieldError;
import org.springframework.validation.ObjectError;

import java.util.List;


public class ServiceResponse {

    private Object serviceResponse;
    private String serviceStatus;
    private Object serviceError;

    public static final String STATUS_FAIL="Fail";
    public static final String BAD_REQUEST="Bad Request";
    public static final String STATUS_SUCCESS="Success";
    public static final String PUBLISHED="PUBLISHED";
    public static final String DATA_NOT_FOUND="Data Not Found";
    public static final String SOMETHING_WENT_WRONG="Something Went Wrong";

    public ServiceResponse() {

    }
    public ServiceResponse(final String message) {
        super();
        this.setServiceResponse(message);
    }

    public ServiceResponse(final Object message, final String error, String status) {
        super();
        this.setServiceResponse(message);
        this.setServiceError(error);
        this.setServiceStatus(status);
    }

    public ServiceResponse(final List<FieldError> fieldErrors, final List<Object> globalErrors, final String status) {
        super();
        final ObjectMapper mapper = new ObjectMapper();
        try {
            this.setServiceResponse(mapper.writeValueAsString(fieldErrors));
            this.setServiceError(mapper.writeValueAsString(globalErrors));
            this.setServiceStatus(status);
        } catch (final JsonProcessingException e) {
            this.setServiceResponse("");
            this.setServiceError("");
            this.setServiceStatus(status);
        }
    }

    public ServiceResponse(List<FieldError> fieldErrors, List<ObjectError> globalErrors) {
        // TODO Auto-generated constructor stub
        super();
        final ObjectMapper mapper = new ObjectMapper();
        try {
            this.setServiceResponse(mapper.writeValueAsString(fieldErrors));
            this.setServiceError(mapper.writeValueAsString(globalErrors));
        } catch (final JsonProcessingException e) {
            this.setServiceResponse("");
            this.setServiceError("");
        }
    }

    public ServiceResponse(String message, String serviceError) {
        // TODO Auto-generated constructor stub
        super();
        this.setServiceResponse(message);
        this.setServiceError(serviceError);
    }

    /**
     * @return the serviceResponse
     */
    public Object getServiceResponse() {
        return serviceResponse;
    }
    /**
     * @param serviceResponse the serviceResponse to set
     */
    public void setServiceResponse(Object serviceResponse) {
        this.serviceResponse = serviceResponse;
    }
    /**
     * @return the serviceStatus
     */
    //@ApiModelProperty
    public String getServiceStatus() {
        if(serviceStatus==null)
            return "";
        return serviceStatus;
    }
    /**
     * @param serviceStatus the serviceStatus to set
     */
    public void setServiceStatus(String serviceStatus) {

        this.serviceStatus = serviceStatus;
    }
    /**
     * @return the serviceError
     */
    //@ApiModelProperty
    public Object getServiceError() {
        if(serviceError==null)
            return "";
        return serviceError;
    }
    /**
     * @param serviceError the serviceError to set
     */
    public void setServiceError(Object serviceError) {
        this.serviceError = serviceError;
    }

    //For custom logging
    public String toString() {
        return "ServiceResponse [serviceResponse=" + serviceResponse + ", serviceStatus=" + serviceStatus
                + ", serviceError=" + serviceError + "]";
    }

    // Global Response Wrapper
    public static ResponseEntity<ServiceResponse> wrapResponse(ServiceResponse response){
        if(response.getServiceStatus().equals(ServiceResponse.STATUS_SUCCESS)){
            return ResponseEntity.ok(response);
        }
        return ResponseEntity.internalServerError().body(response);
    }


}
