export type CohortKey = 'all' | 'batch' | 'stream'

export interface Cohort {
  label: string
  carts: number
  purchases: number
  mature: number
  maturePurchases: number
  abandoned: number
  pending: number
  revenue: number
  unconvertedValue: number
  stages: number[]
}

export const cohorts: Record<CohortKey, Cohort> = {
  all: {
    label: 'All journeys',
    carts: 2110,
    purchases: 669,
    mature: 2100,
    maturePurchases: 665,
    abandoned: 1435,
    pending: 6,
    revenue: 10667495,
    unconvertedValue: 24092940,
    stages: [2100, 859, 795, 665, 665],
  },

  batch: {
    label: 'Historical',
    carts: 2000,
    purchases: 627,
    mature: 2000,
    maturePurchases: 627,
    abandoned: 1373,
    pending: 0,
    revenue: 9978723,
    unconvertedValue: 23030536,
    stages: [2000, 809, 748, 627, 627],
  },

  stream: {
    label: 'Streaming',
    carts: 110,
    purchases: 42,
    mature: 100,
    maturePurchases: 38,
    abandoned: 62,
    pending: 6,
    revenue: 688772,
    unconvertedValue: 1062404,
    stages: [100, 50, 47, 38, 38],
  },
}

export const stageNames = [
  'Cart Added',
  'Checkout Started',
  'Payment Attempted',
  'Payment Successful',
  'Order Confirmed',
]

export const pipeline = {
  bronzeEvents: 11169,
  silverEvents: 11169,
  rejectedEvents: 0,
  duration: 221,
  tasks: [
    {
      name: 'Ingestion',
      description: 'Batch and incremental streaming ingestion',
      seconds: 76,
    },
    {
      name: 'Silver ETL',
      description: 'Cleaning, deduplication and data quality',
      seconds: 41,
    },
    {
      name: 'Gold Warehouse',
      description: 'Aggregations and dimensional modeling',
      seconds: 38,
    },
    {
      name: 'Business Analytics',
      description: 'Conversion and abandonment analysis',
      seconds: 23,
    },
    {
      name: 'Quality Monitoring',
      description: 'Integration tests and operational logging',
      seconds: 37,
    },
  ],
}

export const executionHistory = [
  {
    name: 'Initial end-to-end execution',
    status: 'Succeeded',
    duration: '3m 41s',
  },
  {
    name: 'Controlled failure test',
    status: 'Failed intentionally',
    duration: '2m 34s',
  },
  {
    name: 'Repaired execution',
    status: 'Succeeded',
    duration: '3m 12s',
  },
]

export function percentage(
  numerator: number,
  denominator: number,
): string {
  return denominator === 0
    ? '0.00'
    : ((numerator / denominator) * 100).toFixed(2)
}

export function numberFormat(value: number): string {
  return new Intl.NumberFormat('en-IN').format(value)
}

export function currency(value: number): string {
  return new Intl.NumberFormat('en-IN', {
    style: 'currency',
    currency: 'INR',
    maximumFractionDigits: 0,
  }).format(value)
}