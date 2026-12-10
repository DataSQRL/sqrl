/*
 * Copyright © 2021 DataSQRL (contact@datasqrl.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datasqrl.function.translation.postgres.builtinflink;

import lombok.experimental.UtilityClass;

/**
 * Converts a pattern of Java's {@code DateTimeFormatter}, which Flink's {@code DATE_FORMAT} formats
 * a timestamp with, into a {@code to_char} pattern of Postgres. It converts the fields that format
 * the same in both and rejects the others, such as week-based fields, eras and time zones.
 */
@UtilityClass
class JavaDateTimePattern {

  /**
   * Returns the {@code to_char} pattern of {@code pattern}.
   *
   * @throws IllegalArgumentException if the pattern has a field that Postgres can't format the
   *     same, or is malformed
   */
  static String toPostgres(String pattern) {
    var result = new StringBuilder();
    var literal = new StringBuilder();
    var previousField = "";
    var i = 0;
    while (i < pattern.length()) {
      var c = pattern.charAt(i);
      if (c == '\'') {
        i = readQuoted(pattern, i, literal);
        continue;
      }
      if (!isPatternLetter(c)) {
        if ("[]{}#".indexOf(c) >= 0) {
          throw new IllegalArgumentException(
              "DATE_FORMAT pattern '%s' has the reserved character '%s'".formatted(pattern, c));
        }
        literal.append(c);
        i++;
        continue;
      }

      var count = 1;
      while (i + count < pattern.length() && pattern.charAt(i + count) == c) {
        count++;
      }
      var field = field(pattern, c, count);
      if (literal.isEmpty() && endsWithStartOf(previousField, field)) {
        // An empty literal keeps Postgres from reading DD followed by Dy as DDD followed by y
        result.append("\"\"");
      }
      appendLiteral(result, literal);
      result.append(field);
      previousField = field;
      i += count;
    }
    appendLiteral(result, literal);
    return result.toString();
  }

  private static boolean endsWithStartOf(String previousField, String field) {
    return !previousField.isEmpty()
        && previousField.charAt(previousField.length() - 1) == field.charAt(0);
  }

  /** Reads the quoted text that starts at {@code start} and returns the index after it. */
  private static int readQuoted(String pattern, int start, StringBuilder literal) {
    var i = start + 1;
    if (i < pattern.length() && pattern.charAt(i) == '\'') {
      literal.append('\'');
      return i + 1;
    }

    while (i < pattern.length()) {
      var c = pattern.charAt(i);
      if (c != '\'') {
        literal.append(c);
        i++;
      } else if (i + 1 < pattern.length() && pattern.charAt(i + 1) == '\'') {
        literal.append('\'');
        i += 2;
      } else {
        return i + 1;
      }
    }
    throw new IllegalArgumentException(
        "DATE_FORMAT pattern '%s' has an unclosed quote".formatted(pattern));
  }

  /** Appends the literal text, in double quotes unless it has no letters, and clears it. */
  private static void appendLiteral(StringBuilder result, StringBuilder literal) {
    var text = literal.toString();
    literal.setLength(0);
    if (text.chars().noneMatch(c -> Character.isLetter(c) || c == '"' || c == '\\')) {
      result.append(text);
      return;
    }

    result.append('"').append(text.replace("\\", "\\\\").replace("\"", "\\\"")).append('"');
  }

  private static boolean isPatternLetter(char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
  }

  private static String field(String pattern, char letter, int count) {
    var field =
        switch (letter) {
          case 'y', 'u' -> pick(count, "FMYYYY", "YY", "FMYYYY", "YYYY");
          case 'M', 'L' -> pick(count, "FMMM", "MM", "Mon", "FMMonth");
          case 'd' -> pick(count, "FMDD", "DD");
          case 'D' -> pick(count, "FMDDD", null, "DDD");
          case 'Q', 'q' -> pick(count, "Q");
          case 'E' -> pick(count, "Dy", "Dy", "Dy", "FMDay");
          case 'a' -> pick(count, "AM");
          case 'H' -> pick(count, "FMHH24", "HH24");
          case 'h' -> pick(count, "FMHH12", "HH12");
          case 'm' -> pick(count, "FMMI", "MI");
          case 's' -> pick(count, "FMSS", "SS");
          case 'S' -> fraction(count);
          default -> null;
        };
    if (field == null) {
      throw new IllegalArgumentException(
          "Postgres can't format the field '%s' of the DATE_FORMAT pattern '%s'"
              .formatted(String.valueOf(letter).repeat(count), pattern));
    }
    return field;
  }

  /** The field for {@code count} letters, or null if there's none. */
  private static String pick(int count, String... fields) {
    if (count > fields.length) {
      return null;
    }
    return fields[count - 1];
  }

  /** The first digits of the fraction of a second: Postgres has up to six, the rest are 0. */
  private static String fraction(int count) {
    if (count <= 6) {
      return "FF" + count;
    }
    if (count <= 9) {
      return "FF6" + "0".repeat(count - 6);
    }
    return null;
  }
}
