package br.avml.eda;

import com.fasterxml.jackson.databind.JsonNode;

class ProcessResult {
    private JsonNode successPayload;
    private JsonNode errorPayload;
    
    public ProcessResult(JsonNode success, JsonNode error) {
        this.successPayload = success;
        this.errorPayload = error;
    }
    public boolean isSuccess() { return successPayload != null; }
    public JsonNode getSuccessPayload() { return successPayload; }
    public JsonNode getErrorPayload() { return errorPayload; }
}