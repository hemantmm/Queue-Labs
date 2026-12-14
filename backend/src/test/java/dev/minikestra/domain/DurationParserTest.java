package dev.minikestra.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class DurationParserTest {

    @Test
    void parsesEachUnit() {
        assertThat(DurationParser.parse("250ms")).isEqualTo(Duration.ofMillis(250));
        assertThat(DurationParser.parse("30s")).isEqualTo(Duration.ofSeconds(30));
        assertThat(DurationParser.parse("5m")).isEqualTo(Duration.ofMinutes(5));
        assertThat(DurationParser.parse("1h")).isEqualTo(Duration.ofHours(1));
    }

    @Test
    void rejectsBareNumbersAndUnknownUnits() {
        assertThatThrownBy(() -> DurationParser.parse("10")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DurationParser.parse("10d")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DurationParser.parse("")).isInstanceOf(IllegalArgumentException.class);
    }
}
