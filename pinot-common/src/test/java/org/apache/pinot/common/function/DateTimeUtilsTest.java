/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.common.function;

import org.joda.time.DateTime;
import org.joda.time.DateTimeFieldType;
import org.joda.time.DateTimeZone;
import org.joda.time.MutableDateTime;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;


/// Tests for [DateTimeUtils], especially the start of buckets around clock changes.
public class DateTimeUtilsTest {

  @Test(dataProvider = "roundFloorCases")
  public void testRoundFloor(String zone, DateTimeFieldType fieldType, int size, String time, String expected) {
    MutableDateTime dateTime = new MutableDateTime(new DateTime(time).getMillis(), DateTimeZone.forID(zone));
    DateTimeUtils.roundFloor(dateTime, fieldType, size);
    assertEquals(dateTime.toDateTime().toString(), expected);
    // The start of a bucket belongs to the bucket
    DateTimeUtils.roundFloor(dateTime, fieldType, size);
    assertEquals(dateTime.toDateTime().toString(), expected);
  }

  @DataProvider(name = "roundFloorCases")
  public Object[][] roundFloorCases() {
    DateTimeFieldType second = DateTimeFieldType.secondOfMinute();
    DateTimeFieldType minute = DateTimeFieldType.minuteOfHour();
    DateTimeFieldType hour = DateTimeFieldType.hourOfDay();
    DateTimeFieldType day = DateTimeFieldType.dayOfMonth();
    String newYork = "America/New_York";
    String santiago = "America/Santiago";
    String lordHowe = "Australia/Lord_Howe";
    return new Object[][]{
        // No clock change
        {"UTC", DateTimeFieldType.millisOfSecond(), 100, "2025-01-15T13:47:38.456Z", "2025-01-15T13:47:38.400Z"},
        {"UTC", second, 15, "2025-01-15T13:47:38.456Z", "2025-01-15T13:47:30.000Z"},
        {"Asia/Kolkata", minute, 30, "2025-01-15T13:47:38.456+05:30", "2025-01-15T13:30:00.000+05:30"},
        {newYork, hour, 6, "2025-01-15T13:47:38.456-05:00", "2025-01-15T12:00:00.000-05:00"},
        {newYork, day, 7, "2025-01-15T13:47:38.456-05:00", "2025-01-15T00:00:00.000-05:00"},
        // The clock moves from 02:00 to 03:00
        {newYork, hour, 2, "2025-03-09T01:59:59.999-05:00", "2025-03-09T00:00:00.000-05:00"},
        {newYork, hour, 2, "2025-03-09T03:30:00.000-04:00", "2025-03-09T03:00:00.000-04:00"},
        {newYork, hour, 2, "2025-03-09T04:30:00.000-04:00", "2025-03-09T04:00:00.000-04:00"},
        {newYork, hour, 4, "2025-03-09T03:30:00.000-04:00", "2025-03-09T00:00:00.000-05:00"},
        {"Europe/Berlin", hour, 2, "2025-03-30T03:30:00.000+02:00", "2025-03-30T03:00:00.000+02:00"},
        // The clock moves from 00:00 to 01:00
        {santiago, hour, 12, "2025-09-07T01:30:00.000-03:00", "2025-09-07T01:00:00.000-03:00"},
        {santiago, day, 2, "2025-09-08T00:30:00.000-03:00", "2025-09-07T01:00:00.000-03:00"},
        // The clock moves from 02:00 to 02:30, the bucket would start at 02:20
        {lordHowe, minute, 20, "2025-10-05T02:35:00.000+11:00", "2025-10-05T02:30:00.000+11:00"},
        // The clock moves from 00:00 to 01:00 on the first day of the bucket and back on the last day
        {"America/Recife", day, 7, "2000-10-14T23:30:00.000-03:00", "2000-10-08T01:00:00.000-02:00"},
        // The clock moves back from 02:00 to 01:00
        {newYork, hour, 2, "2025-11-02T01:30:00.000-05:00", "2025-11-02T00:00:00.000-04:00"},
        {newYork, minute, 30, "2025-11-02T01:45:00.000-04:00", "2025-11-02T01:30:00.000-04:00"},
        {newYork, minute, 30, "2025-11-02T01:45:00.000-05:00", "2025-11-02T01:30:00.000-05:00"}
    };
  }
}
