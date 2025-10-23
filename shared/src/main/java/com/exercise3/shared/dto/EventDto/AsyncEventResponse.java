package com.exercise3.shared.dto.EventDto;


import lombok.Builder;
import lombok.Data;

import java.time.LocalDateTime;

@Data
@Builder
public class AsyncEventResponse
{
    private String eventId;
    private String message;
    private LocalDateTime createdAt;
}

