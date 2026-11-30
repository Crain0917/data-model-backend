package com.datamodel.dto;

import java.time.LocalDateTime;

public class RunLogVO {

    private LocalDateTime time;
    private String level;
    private String message;

    public static RunLogVO of(LocalDateTime time, String level, String message) {
        RunLogVO vo = new RunLogVO();
        vo.time = time;
        vo.level = level;
        vo.message = message;
        return vo;
    }

    public LocalDateTime getTime() {
        return time;
    }

    public String getLevel() {
        return level;
    }

    public String getMessage() {
        return message;
    }
}
