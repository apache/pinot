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

package org.apache.pinot.segment.local.customobject;

import java.nio.ByteBuffer;


/// Intermediate state used by CovarianceAggregationFunction which helps calculate
/// population covariance and sample covariance
///
/// Keeps the averages and the co-moment, which is the sum of `(x - avg(x)) * (y - avg(y))`. Calculating the covariance
/// from the sums, as `sum(x * y) / count - avg(x) * avg(y)`, subtracts two numbers that are almost equal when the
/// values are large relative to their spread, e.g. timestamps, and the rounding error hides the result.
///
/// An average is kept as a double and the rest that does not fit in it. A row can move the average of many rows by less
/// than the distance between two doubles, and without the rest the average would then not move at all.
///
/// Older versions write and read the sums and the count only, so these are still kept, and written first. Once a tuple
/// contains rows from an older version, its covariance is calculated from the sums, as the older version does.
///
/// @see <a href="https://en.wikipedia.org/wiki/Algorithms_for_calculating_variance#Covariance">Covariance</a>
public class CovarianceTuple implements Comparable<CovarianceTuple> {

  private double _sumX;
  private double _sumY;
  private double _sumXY;
  private long _count;
  private double _avgX;
  private double _avgXRest;
  private double _avgY;
  private double _avgYRest;
  private double _coMoment;
  // Whether the averages and the co-moment are not known for a part of the rows
  private boolean _sumsOnly;

  public CovarianceTuple() {
  }

  /// Creates a tuple from sums only.
  public CovarianceTuple(double sumX, double sumY, double sumXY, long count) {
    _sumX = sumX;
    _sumY = sumY;
    _sumXY = sumXY;
    _count = count;
    _sumsOnly = count > 0;
  }

  /// Adds one row.
  public void apply(double x, double y) {
    _sumX += x;
    _sumY += y;
    _sumXY += x * y;
    _count++;
    double deltaX = x - _avgX - _avgXRest;
    double deltaY = y - _avgY - _avgYRest;
    double weight = 1.0 / _count;
    moveAverages(deltaX * weight, deltaY * weight);
    _coMoment += deltaX * (y - _avgY - _avgYRest);
  }

  private void moveAverages(double stepX, double stepY) {
    stepX += _avgXRest;
    double avgX = _avgX + stepX;
    _avgXRest = getRest(_avgX, stepX, avgX);
    _avgX = avgX;
    stepY += _avgYRest;
    double avgY = _avgY + stepY;
    _avgYRest = getRest(_avgY, stepY, avgY);
    _avgY = avgY;
  }

  /// Returns what rounding removed from `sum = a + b`.
  /// @see <a href="https://en.wikipedia.org/wiki/2Sum">2Sum</a>
  private static double getRest(double a, double b, double sum) {
    double roundedB = sum - a;
    return (a - (sum - roundedB)) + (b - roundedB);
  }

  /// Adds rows of which only the sums are known.
  public void apply(double sumX, double sumY, double sumXY, long count) {
    apply(new CovarianceTuple(sumX, sumY, sumXY, count));
  }

  public void apply(CovarianceTuple covarianceTuple) {
    if (covarianceTuple._count == 0) {
      return;
    }
    if (_count == 0) {
      // Moving the averages from 0 would round them and lose their rests
      _avgX = covarianceTuple._avgX;
      _avgXRest = covarianceTuple._avgXRest;
      _avgY = covarianceTuple._avgY;
      _avgYRest = covarianceTuple._avgYRest;
      _coMoment = covarianceTuple._coMoment;
    } else {
      double count = _count + covarianceTuple._count;
      double deltaX = covarianceTuple._avgX - _avgX + (covarianceTuple._avgXRest - _avgXRest);
      double deltaY = covarianceTuple._avgY - _avgY + (covarianceTuple._avgYRest - _avgYRest);
      // Scale one delta first, the product of both can be too large for a double
      _coMoment += covarianceTuple._coMoment + deltaX * (_count / count * covarianceTuple._count) * deltaY;
      moveAverages(deltaX * (covarianceTuple._count / count), deltaY * (covarianceTuple._count / count));
    }
    _sumsOnly |= covarianceTuple._sumsOnly;
    _sumX += covarianceTuple._sumX;
    _sumY += covarianceTuple._sumY;
    _sumXY += covarianceTuple._sumXY;
    _count += covarianceTuple._count;
  }

  public double getSumX() {
    return _sumX;
  }

  public double getSumY() {
    return _sumY;
  }

  public double getSumXY() {
    return _sumXY;
  }

  public long getCount() {
    return _count;
  }

  public double getPopulationCovariance() {
    return getCovariance(_count);
  }

  public double getSampleCovariance() {
    return getCovariance(_count - 1);
  }

  private double getCovariance(double divisor) {
    // The co-moment is not finite when a value is not finite, or when it is too large for a double
    if (_sumsOnly || !Double.isFinite(_coMoment)) {
      return _sumXY / divisor - (_sumX * _sumY) / (_count * divisor);
    }
    return _coMoment / divisor;
  }

  public byte[] toBytes() {
    ByteBuffer byteBuffer = ByteBuffer.allocate(Double.BYTES * (_sumsOnly ? 3 : 8) + Long.BYTES);
    byteBuffer.putDouble(_sumX);
    byteBuffer.putDouble(_sumY);
    byteBuffer.putDouble(_sumXY);
    byteBuffer.putLong(_count);
    if (!_sumsOnly) {
      byteBuffer.putDouble(_avgX);
      byteBuffer.putDouble(_avgXRest);
      byteBuffer.putDouble(_avgY);
      byteBuffer.putDouble(_avgYRest);
      byteBuffer.putDouble(_coMoment);
    }
    return byteBuffer.array();
  }

  public static CovarianceTuple fromBytes(byte[] bytes) {
    return fromByteBuffer(ByteBuffer.wrap(bytes));
  }

  public static CovarianceTuple fromByteBuffer(ByteBuffer byteBuffer) {
    CovarianceTuple covarianceTuple =
        new CovarianceTuple(byteBuffer.getDouble(), byteBuffer.getDouble(), byteBuffer.getDouble(),
            byteBuffer.getLong());
    if (byteBuffer.hasRemaining()) {
      covarianceTuple._avgX = byteBuffer.getDouble();
      covarianceTuple._avgXRest = byteBuffer.getDouble();
      covarianceTuple._avgY = byteBuffer.getDouble();
      covarianceTuple._avgYRest = byteBuffer.getDouble();
      covarianceTuple._coMoment = byteBuffer.getDouble();
      covarianceTuple._sumsOnly = false;
    }
    return covarianceTuple;
  }

  @Override
  public int compareTo(CovarianceTuple covarianceTuple) {
    if (_count == 0) {
      if (covarianceTuple._count == 0) {
        return 0;
      } else {
        return -1;
      }
    } else {
      if (covarianceTuple._count == 0) {
        return 1;
      } else {
        double cov1 = getPopulationCovariance();
        double cov2 = covarianceTuple.getPopulationCovariance();
        if (cov1 > cov2) {
          return 1;
        } else if (cov1 < cov2) {
          return -1;
        } else {
          return 0;
        }
      }
    }
  }
}
