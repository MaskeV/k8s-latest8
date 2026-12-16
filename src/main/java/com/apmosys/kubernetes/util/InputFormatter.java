package com.apmosys.kubernetes.util;


import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

public class InputFormatter {
    public static List<String> getIndicesInRange(String indexPattern, String st, String et) {
        try {
            DateTimeFormatter inputFormatter;
            if (st != null && st.trim().length() == 14 && et != null && et.trim().length() == 14) {
                inputFormatter = DateTimeFormatter.ofPattern("yyyyMMddHHmmss");
            } else if (st != null && st.trim().length() == 12 && et != null && et.trim().length() == 12) {
                inputFormatter = DateTimeFormatter.ofPattern("yyyyMMddHHmm");
            } else {
                return List.of(indexPattern);
            }

            DateTimeFormatter indexFormatter = DateTimeFormatter.ofPattern("yyyyMMdd");

            if (st.isEmpty() || et.isEmpty()) {
                return List.of(indexPattern);
            }

            LocalDate startDate = LocalDateTime.parse(st, inputFormatter).toLocalDate();
            LocalDate endDate = LocalDateTime.parse(et, inputFormatter).toLocalDate();
            indexPattern = indexPattern.replace("*", "");
            List<String> indices = new ArrayList<>();

            while (!startDate.isAfter(endDate)) {
                indices.add(indexPattern + startDate.format(indexFormatter));
                startDate = startDate.plusDays(1);
            }
            return indices;
        } catch (Exception e) {
            return List.of(indexPattern);
        }
    }

    public static boolean validateStAndEt(String st, String et) {
        return st != null && et != null && (st.matches("\\d{12}") && et.matches("\\d{12}") ||
                st.matches("\\d{14}") && et.matches("\\d{14}"));
    }
}
