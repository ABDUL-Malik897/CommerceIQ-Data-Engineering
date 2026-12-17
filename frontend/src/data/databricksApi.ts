import { cohorts, pipeline } from './commerceiqSnapshot'
import type { Cohort } from './commerceiqSnapshot'

export interface SnapshotInfo {
  analysisAsOf: string
  retrievedAt: string
}

export interface RunAudit {
  runId: string
  completedAt: string
  status: string
  totalCarts: number
  purchases: number
  revenue: number
}

export const apiRuns: RunAudit[] = []

function record(value: unknown): Record<string, unknown> {
  if (
    value === null ||
    typeof value !== 'object' ||
    Array.isArray(value)
  ) {
    throw new Error('Invalid API response')
  }

  return value as Record<string, unknown>
}

function numeric(value: unknown): number {
  if (
    typeof value !== 'number' ||
    !Number.isFinite(value) ||
    value < 0
  ) {
    throw new Error('Invalid numeric field')
  }

  return value
}

function stringValue(value: unknown): string {
  if (typeof value !== 'string') {
    throw new Error('Invalid text field')
  }

  return value
}

function parseCohort(value: unknown): Cohort {
  const row = record(value)

  if (
    !Array.isArray(row.stages) ||
    row.stages.length !== 5
  ) {
    throw new Error('Invalid funnel data')
  }

  return {
    label: stringValue(row.label),
    carts: numeric(row.carts),
    purchases: numeric(row.purchases),
    mature: numeric(row.mature),
    maturePurchases: numeric(row.maturePurchases),
    abandoned: numeric(row.abandoned),
    pending: numeric(row.pending),
    revenue: numeric(row.revenue),
    unconvertedValue: numeric(row.unconvertedValue),
    stages: row.stages.map(numeric),
  }
}

export async function refreshDatabricksData():
  Promise<SnapshotInfo> {

  const controller = new AbortController()

  const timeout = window.setTimeout(
    () => controller.abort(),
    180000,
  )

  try {
    const response = await fetch(
      (window.location.hostname === 'localhost' ||
       window.location.hostname === '127.0.0.1')
        ? 'http://127.0.0.1:8000/api/snapshot'
        : 'https://commerceiq-cloud-api.onrender.com/api/snapshot',
      {
        signal: controller.signal,
        cache: 'no-store',
      },
    )

    if (!response.ok) {
      throw new Error(
        `Databricks API returned HTTP ${response.status}`,
      )
    }

    const body = record(await response.json())

    if (body.source !== 'databricks') {
      throw new Error('Unexpected API source')
    }

    const raw = record(body.cohorts)

    const nextCohorts = {
      all: parseCohort(raw.all),
      batch: parseCohort(raw.batch),
      stream: parseCohort(raw.stream),
    }

    const rawPipeline = record(body.pipeline)

    const nextPipeline = {
      bronzeEvents: numeric(rawPipeline.bronzeEvents),
      silverEvents: numeric(rawPipeline.silverEvents),
      rejectedEvents: numeric(rawPipeline.rejectedEvents),
    }

    if (!Array.isArray(body.runs) || !body.runs.length) {
      throw new Error('Invalid pipeline history')
    }

    const nextRuns = body.runs.map((item: unknown) => {
      const run = record(item)

      return {
        runId: stringValue(run.runId),
        completedAt: stringValue(run.completedAt),
        status: stringValue(run.status),
        totalCarts: numeric(run.totalCarts),
        purchases: numeric(run.purchases),
        revenue: numeric(run.revenue),
      }
    })

    const info = {
      analysisAsOf: stringValue(body.analysisAsOf),
      retrievedAt: stringValue(body.retrievedAt),
    }

    if (
      !Number.isFinite(Date.parse(info.analysisAsOf)) ||
      !Number.isFinite(Date.parse(info.retrievedAt))
    ) {
      throw new Error('Invalid snapshot timestamp')
    }

    // Apply only a fully validated API response.
    Object.assign(cohorts, nextCohorts)
    Object.assign(pipeline, nextPipeline)

    apiRuns.splice(0, apiRuns.length, ...nextRuns)

    return info

  } finally {
    window.clearTimeout(timeout)
  }
}

