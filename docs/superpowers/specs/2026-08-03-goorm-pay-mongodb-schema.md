# goorm_pay MongoDB 실 스키마 기록

**작성일:** 2026-08-03
**목적:** 2nd POC(Airflow batch orchestration)의 실데이터 소스 조사 결과. `goorm_pay` DB(dev, MCP 환경명 `dev_goorm_pay`)에 존재하는 모든 컬렉션의 스키마를 기록한다. `arkain_pay`는 사용하지 않기로 결정됨(별도 서비스, 다른 코드베이스).

**출처:**
- 필드 정의: `/Users/taek/Desktop/goorm/goorm-pay-v2-develop` 레포의 `models/*/db.js` (Mongoose 스키마, 17개 모델 전수 확인)
- 실존 여부/문서 수: speedwagon-mongodb MCP `collection_stats` (env: `dev_goorm_pay`), 2026-08-03 기준

컬렉션명은 Mongoose 기본 규칙(모델명 pluralize)을 따른다. 코드에 명시적 3번째 인자(collection name override)가 없으므로 전부 자동 변환된 이름이 실제 컬렉션명이다.

---

## 실데이터 있음 (dev 기준)

### `pay_logs` (모델: `payLog`) — 20건
결제(구매) 기록. 1st POC의 `purchases` 개념에 대응하는 fact 성격의 컬렉션.

```js
{
  invoiceId: String,       // required
  orderId: String,         // required
  pgService: String,       // 'bootpay' | 'naver' | ...
  pg: String,               // 'danal' | '토스' | 'naver' | ...
  pgMethod: String,
  pgRaw: Object,            // PG사 원본 응답 전체 (raw payload)
  userId: String,           // 구글 계정 기반 해시형 식별자 (PII 아님, 이미 익명화됨)
  productId: String,        // 강의 id (예: lec_KFTDZ_...)
  productOwner: String,     // 강의 소유자(강사) userId
  refundPossible: Boolean,  // default: true
  refundRequestUserId: String,
  refundReason: String,
  serviceType: String,      // 'edu'
  status: String,           // COMPLETE | CANCEL | WILL_CANCEL
  statusCode: Number,       // 1 | 3 | 4
  unit: String,             // 'krw' | 'usd'
  totalPayAmount: Number,
  fullPrice: Number,
  quantity: Number,
  revenue: Number,
  fees: Number,
  saleDetails: {
    salePercent: Number,
    saleAmount: Number,
    couponSalePercent: Number,
    couponSaleAmount: Number,
    couponCode: String,
    couponId: String,
  },
  revenueSettlementRate: Number,
  revenueSettlementTargetPrice: Number,
  revenueSettlementDate: Date,
  canceledAt: Date,
  reservedCancellationAt: Date,
  cardNumber: String,       // 마스킹된 형태로 저장됨 (예: "4045 77** **** 4606")
  createdAt: Date,          // timestamps: true
  updatedAt: Date,
}
```

### `pay_status_logs` (모델: `payStatusLog`) — 24건
`pay_logs`의 상태 변경 이력(감사 로그). `orderId` 기준으로 여러 건 존재 가능(결제완료 1건 + 취소 1건 등).

```js
{
  orderId: String,
  pgService: String,
  pg: String,
  serviceType: String,
  status: String,           // COMPLETE | CANCEL
  statusCode: Number,       // 1 | 3
  unit: String,
  productId: String,
  productOwner: String,
  userId: String,
  quantity: Number,
  totalPayAmount: Number,
  fullPrice: Number,
  saleDetails: { salePercent, saleAmount, couponSalePercent, couponSaleAmount, couponCode, couponId },
  refundPossible: Boolean,
  createdAt: Date,          // timestamps: { createdAt: true, updatedAt: false }
}
```

### `products` (모델: `product`) — 179건, **레거시+v2 스키마 혼재**
강의/상품 카탈로그(dimension). 최신순 정렬 시 상단은 v2(camelCase, Stripe) 스키마, 하단(오래된 문서, 2018~)은 구버전 snake_case 스키마. 마이그레이션 없이 공존 중.

현재 코드(v2) 기준 스키마:
```js
{
  v2: Boolean,               // default: true
  id: String,                // required
  name: String,
  serviceType: String,       // 'ide' 등
  price: Number,
  discount: Number,
  discountedPrice: Number,
  periodType: String,
  pricingType: String,       // 'credit' | 'membership' | ...
  selling: Boolean,
  auto: Boolean,
  unit: String,
  couponId: String,
  discountId: String,
  option: Boolean,
  stripe: { productId: String, priceId: String, allowPromotionCodes: Boolean },
  paypal: { productId: String, planId: String },
  createdAt: Date,
  updatedAt: Date,
}
```

레거시(구버전, DB에서 실측된 필드 — 코드베이스에는 더 이상 정의 없음, 과거 스키마 잔존):
```js
{
  pay_id: String,
  product_id: String,
  product_price: Number,
  service_type: String,
  product_name: String,
  discount: Number,
  discounted_price: Number,
  period_type: String,
  date: String,               // ISO date string
  pricing_type: String,
  selling: Boolean,
  product_price_usd: Number,
  discounted_price_usd: Number,
  auto: Boolean,
  revenue_usd: Number,
  reserve_revenue: Number,
  revenue: Number,
}
```

---

## 컬렉션은 존재하나 dev 환경에 데이터 없음 (0건)

스키마는 코드 기준으로 확정, 향후 실데이터가 쌓이면 그대로 사용 가능.

### `coupons` (모델: `coupon`)
```js
{ id: String, name: String, code: String, startDate: Date, endDate: Date, percentOff: Number, basedDiscountedPrice: Boolean, stripe: { coupon: String } }
```

### `difference_settlement_logs` (모델: `differenceSettlementLog`)
```js
{ id: String, orderId: String, paymentId: String, payHistId: String, resultCode: String, resultMessage: String, resultBody: Object, requestData: Object, createdAt: Date, updatedAt: Date }
```

### `events` (모델: `event`)
```js
{ event: String /* enum: PAY_LOG.NON_REFUNDABLE */, targetType: String /* enum: PAY_LOG */, targets: [String], data: Object, createdAt: Date, updatedAt: Date }
```

### `pay_settlements` (모델: `paySettlement`)
```js
{ year: Number, month: Number, userId: String, total: Number, refund: Number, fees: Number, settlement: Number, statusCode: Number, settlementDate: Date }
```

### `pay_settlement_contracts` (모델: `paySettlementContract`)
```js
{ userId: String, version: String /* v1 | v2 */ }
```

### `pay_settlement_rates` (모델: `paySettlementRate`)
```js
{
  serviceType: String, target: String /* all | product */, productId: String,
  startDate: Date, endDate: Date,
  preferentialRate: [{ percent: { gte, gt, lte, lt }, value: Number }],
  normalRate: [{ percent: { gte, gt, lte, lt }, value: Number }],
  preferentialRateCoverage: { month: Number, day: Number },
  v3: Boolean,
}
```

### `payment_users` (모델: `paymentUser`)
```js
{ userId: String, stripe: { customerId: String }, createdAt: Date, updatedAt: Date }
```

### `subscriptions` (모델: `subscription`)
```js
{
  id: String, pgService: String, pg: String, pgMethod: String, pgRaw: Object,
  userId: String, userType: String,           // organization 결제 시 userId 자리에 organizationId
  productId: String, periodType: String, pricingType: String, serviceType: String,
  status: String,      // WAIT | ACTIVE | CANCEL | WILL_CANCEL | FAILED | REQUIRE_AUTHENTICATION
  statusCode: Number,
  cancelRequestUserId: String, cancelReason: String, couponId: String,
  activedAt: Date, reservedCancellationAt: Date, canceledAt: Date, cardNumber: String,
  manual: Boolean, cyclesCount: Number, nextBillingDate: Date, retryCount: Number,  // 수동 정기결제 전용
  stripe: { itemId: String },                                                       // stripe 전용
  createdAt: Date, updatedAt: Date,
}
```

### `subscription_coupons` (모델: `subscriptionCoupon`)
```js
{ id: String, name: String, code: String, startDate: Date, endDate: Date, redeemCountPerSubscription: Number, percentOff: Number, amountOff: Number, basedDiscountedPrice: Boolean, stripe: { code: String } }
```

### `subscription_discounts` (모델: `subscriptionDiscount`)
```js
{ id: String, name: String, basedDiscountedPrice: Boolean, discountType: String /* quantity|percent|amount */, discount: Object, startDate: Date, endDate: Date, createdAt: Date, updatedAt: Date }
```

### `subscription_logs` (모델: `subscriptionLog`)
```js
{
  orderId: String, pgService: String, pg: String, pgMethod: String, pgRaw: Object,
  subscriptionId: String, userId: String, userType: String, productId: String,
  periodType: String, pricingType: String, refundRequestUserId: String, refundReason: String,
  serviceType: String, status: String, statusCode: Number, unit: String,
  totalPayAmount: Number, refundPayAmount: Number, discountAmount: Number, couponId: String,
  canceledAt: Date, reservedCancellationAt: Date, optionProducts: Array, cardNumber: String,
  createdAt: Date, updatedAt: Date,
}
```

### `subscription_options` (모델: `subscriptionOption`)
```js
{ subscriptionId: String, subscriptionItemId: String, stripe: { itemId: String }, userId: String, userType: String, productId: String, periodType: String, pricingType: String, waitCount: Number, activeCount: Number, nextActiveCount: Number, createdAt: Date, updatedAt: Date }
```

### `subscription_status_logs` (모델: `subscriptionStatusLog`)
```js
{ orderId: String, subscriptionId: String, userId: String, pgService: String, serviceType: String, totalPayAmount: Number, status: String, statusCode: Number, unit: String, refundReason: String, createdAt: Date }
```

### `subscription_users` (모델: `subscriptionUser`)
```js
{ userId: String, userType: String, stripe: { customerId: String }, createdAt: Date, updatedAt: Date }
```

---

## 요약

- 단건결제(`pay_*`) 계열은 dev에 실데이터가 있음(`pay_logs`, `pay_status_logs`, `products`).
- 정기결제(`subscription_*`) 계열은 dev에 데이터가 전혀 없음 — 스키마만 확정, 실데이터 없이 진행해야 함.
- `enrollments`에 정확히 대응하는 컬렉션은 없음(1st POC 스키마 계약 폐기 결정, "결제=수강" 구조라 `pay_logs`가 그 역할을 겸함).
- `arkain_pay`는 별도 서비스(다른 레포/스키마)로, 이번 POC 범위에서 제외.
