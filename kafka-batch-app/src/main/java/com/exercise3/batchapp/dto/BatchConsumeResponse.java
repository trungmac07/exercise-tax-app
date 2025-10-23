package com.exercise3.batchapp.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BatchConsumeResponse {
    private List<String> events;
    private long remainingCount;
    private boolean hasMore;
}



