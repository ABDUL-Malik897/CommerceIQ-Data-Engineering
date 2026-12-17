import { useState } from 'react'
import {
  HashRouter,
  NavLink,
  Navigate,
  Route,
  Routes,
} from 'react-router-dom'

import {
  Activity,
  AlertTriangle,
  ArrowDown,
  ArrowRight,
  BarChart3,
  CheckCircle2,
  Database,
  Download,
  Filter,
  GitBranch,
  LayoutDashboard,
  Layers,
  Menu,
  PlayCircle,
  RotateCcw,
  ShoppingCart,
  Workflow,
  X,
} from 'lucide-react'

import {
  BarChart,
  Bar,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts'

import type {
  CohortKey,
  Cohort,
} from './data/commerceiqSnapshot'

import {
  cohorts,
  currency,
  executionHistory,
  numberFormat,
  percentage,
  pipeline,
  stageNames,
} from './data/commerceiqSnapshot'

import {
  apiRuns,
  refreshDatabricksData,
} from './data/databricksApi'

import type {
  SnapshotInfo,
} from './data/databricksApi'

import './App.css'

const navigation = [
  {
    path: '/',
    label: 'Overview',
    icon: LayoutDashboard,
  },
  {
    path: '/conversion',
    label: 'Conversion Intelligence',
    icon: Filter,
  },
  {
    path: '/analytics',
    label: 'Business Analytics',
    icon: BarChart3,
  },
  {
    path: '/pipelines',
    label: 'Pipeline Monitoring',
    icon: Activity,
  },
  {
    path: '/simulator',
    label: 'Event Simulator',
    icon: PlayCircle,
  },
  {
    path: '/architecture',
    label: 'Architecture',
    icon: GitBranch,
  },
]

function downloadFile(
  filename: string,
  content: string,
  mimeType: string,
) {
  const blob = new Blob([content], {
    type: mimeType,
  })

  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')

  link.href = url
  link.download = filename

  document.body.appendChild(link)
  link.click()
  link.remove()

  window.setTimeout(() => {
    URL.revokeObjectURL(url)
  }, 1000)
}

function PageHeading({
  title,
  description,
}: {
  title: string
  description: string
}) {
  return (
    <div className="page-heading">
      <h1>{title}</h1>
      <p>{description}</p>
    </div>
  )
}

function Kpi({
  label,
  value,
  detail,
}: {
  label: string
  value: string
  detail: string
}) {
  return (
    <article className="kpi-card">
      <span className="kpi-label">{label}</span>
      <strong className="kpi-value">{value}</strong>
      <span className="kpi-detail">{detail}</span>
    </article>
  )
}

function CohortSelector({
  cohort,
  onChange,
}: {
  cohort: CohortKey
  onChange: (value: CohortKey) => void
}) {
  return (
    <label className="cohort-selector">
      <Filter size={17} />
      <span>Cohort</span>

      <select
        value={cohort}
        onChange={(event) =>
          onChange(event.target.value as CohortKey)
        }
      >
        <option value="all">All journeys</option>
        <option value="batch">Historical</option>
        <option value="stream">Streaming</option>
      </select>
    </label>
  )
}

function Overview({
  cohort,
  onChange,
}: {
  cohort: CohortKey
  onChange: (value: CohortKey) => void
}) {
  const data = cohorts[cohort]

  const purchasePct =
    (data.purchases / data.carts) * 100

  const abandonedPct =
    (data.abandoned / data.carts) * 100

  return (
    <>
      <PageHeading
        title="Conversion Overview"
        description="Understand customer journeys, conversion performance and cart drop-offs."
      />

      <CohortSelector
        cohort={cohort}
        onChange={onChange}
      />

      <div className="kpi-grid">
        <Kpi
          label="Total customer carts"
          value={numberFormat(data.carts)}
          detail={data.label}
        />

        <Kpi
          label="Successful purchases"
          value={numberFormat(data.purchases)}
          detail="All observed purchases"
        />

        <Kpi
          label="Observed conversion rate"
          value={`${percentage(
            data.purchases,
            data.carts,
          )}%`}
          detail="Purchases ÷ total carts"
        />

        <Kpi
          label="Simulated revenue"
          value={currency(data.revenue)}
          detail="Verified synthetic data"
        />

        <Kpi
          label="Mature abandonment rate"
          value={`${percentage(
            data.abandoned,
            data.mature,
          )}%`}
          detail="24-hour observation window"
        />

        <Kpi
          label="Pending carts"
          value={numberFormat(data.pending)}
          detail="Not classified as abandoned"
        />
      </div>

      <div className="two-column">
        <section className="panel">
          <h2>Customer journey outcomes</h2>

          <div className="donut-layout">
            <div
              className="donut"
              role="img"
              aria-label={`${data.purchases} purchases, ${data.abandoned} abandoned carts and ${data.pending} pending carts`}
              style={{
                background: `conic-gradient(
                  #0d9488 0% ${purchasePct}%,
                  #f59e0b ${purchasePct}%
                    ${purchasePct + abandonedPct}%,
                  #60a5fa
                    ${purchasePct + abandonedPct}% 100%
                )`,
              }}
            >
              <div className="donut-center">
                <strong>
                  {numberFormat(data.carts)}
                </strong>
                <span>Total carts</span>
              </div>
            </div>

            <div className="legend-list">
              <div>
                <i className="dot teal" />
                Purchased
                <strong>
                  {numberFormat(data.purchases)}
                </strong>
              </div>

              <div>
                <i className="dot amber" />
                Abandoned
                <strong>
                  {numberFormat(data.abandoned)}
                </strong>
              </div>

              <div>
                <i className="dot blue" />
                Pending
                <strong>
                  {numberFormat(data.pending)}
                </strong>
              </div>
            </div>
          </div>
        </section>

        <section className="panel">
          <h2>Conversion measurement</h2>

          <div className="metric-block">
            <span>Observed conversion</span>

            <strong>
              {percentage(
                data.purchases,
                data.carts,
              )}%
            </strong>

            <p>
              Includes all customer journeys.
            </p>
          </div>

          <div className="metric-block highlighted">
            <span>24-hour mature conversion</span>

            <strong>
              {percentage(
                data.maturePurchases,
                data.mature,
              )}%
            </strong>

            <p>
              Only carts that completed the
              observation window.
            </p>
          </div>

          <div className="notice">
            <AlertTriangle size={18} />

            Pending carts are not counted as
            abandoned.
          </div>
        </section>
      </div>

      <section className="panel summary-panel">
        <div>
          <span>Unconverted cart value</span>
          <strong>
            {currency(data.unconvertedValue)}
          </strong>
        </div>

        <div>
          <span>Total processed events</span>
          <strong>
            {numberFormat(pipeline.bronzeEvents)}
          </strong>
          <small>Across all cohorts</small>
        </div>

        <div>
          <span>Rejected events</span>
          <strong className="success-text">
            {pipeline.rejectedEvents}
          </strong>
        </div>
      </section>
    </>
  )
}

function Conversion({
  cohort,
  onChange,
}: {
  cohort: CohortKey
  onChange: (value: CohortKey) => void
}) {
  const data = cohorts[cohort]

  return (
    <>
      <PageHeading
        title="Conversion Intelligence"
        description="Identify where customers leave the purchase journey."
      />

      <CohortSelector
        cohort={cohort}
        onChange={onChange}
      />

      <section className="panel">
        <h2>24-hour mature cart conversion funnel</h2>

        <div className="funnel">
          {data.stages.map((count, index) => (
            <div
              className="funnel-row"
              key={stageNames[index]}
            >
              <span>{stageNames[index]}</span>

              <div className="funnel-track">
                <div
                  className="funnel-bar"
                  style={{
                    width: `${(count / data.mature) * 100}%`,
                  }}
                >
                  {numberFormat(count)}
                </div>
              </div>

              <strong>
                {percentage(count, data.mature)}%
              </strong>
            </div>
          ))}
        </div>

        <p className="muted">
          This funnel excludes carts that have not
          completed the 24-hour observation window.
        </p>
      </section>

      <section className="panel">
        <h2>Stage-by-stage drop-offs</h2>

        <div className="table-scroll">
          <table>
            <thead>
              <tr>
                <th>Previous stage</th>
                <th>Next stage</th>
                <th>Drop-offs</th>
                <th>Drop-off rate</th>
              </tr>
            </thead>

            <tbody>
              {data.stages.slice(1).map(
                (count, index) => (
                  <tr key={stageNames[index + 1]}>
                    <td>{stageNames[index]}</td>
                    <td>{stageNames[index + 1]}</td>

                    <td>
                      {numberFormat(
                        data.stages[index] - count,
                      )}
                    </td>

                    <td>
                      {percentage(
                        data.stages[index] - count,
                        data.stages[index],
                      )}%
                    </td>
                  </tr>
                ),
              )}
            </tbody>
          </table>
        </div>
      </section>
    </>
  )
}

function BusinessAnalytics() {
  const data: Cohort[] = [
    cohorts.batch,
    cohorts.stream,
  ]

  const chartData = data.map((item) => ({
    name: item.label,
    Carts: item.carts,
    Purchases: item.purchases,
  }))

  function exportCsv() {
    const headers =
      'cohort,carts,purchases,mature_carts,abandoned,pending,revenue'

    const rows = data.map((item) =>
      [
        item.label,
        item.carts,
        item.purchases,
        item.mature,
        item.abandoned,
        item.pending,
        item.revenue,
      ].join(','),
    )

    downloadFile(
      'commerceiq-cohorts.csv',
      [headers, ...rows].join('\n'),
      'text/csv',
    )
  }

  return (
    <>
      <div className="heading-actions">
        <PageHeading
          title="Business Analytics"
          description="Compare historical batch and incremental streaming performance."
        />

        <button
          className="button secondary"
          onClick={exportCsv}
        >
          <Download size={18} />
          Export CSV
        </button>
      </div>

      <section className="panel">
        <h2>Historical vs streaming activity</h2>

        <div className="chart-container">
          <ResponsiveContainer
            width="100%"
            height="100%"
          >
            <BarChart data={chartData}>
              <CartesianGrid
                strokeDasharray="3 3"
                vertical={false}
              />

              <XAxis dataKey="name" />
              <YAxis />
              <Tooltip />
              <Legend />

              <Bar
                dataKey="Carts"
                fill="#0d9488"
                radius={[5, 5, 0, 0]}
              />

              <Bar
                dataKey="Purchases"
                fill="#60a5fa"
                radius={[5, 5, 0, 0]}
              />
            </BarChart>
          </ResponsiveContainer>
        </div>
      </section>

      <section className="panel">
        <h2>Cohort comparison</h2>

        <div className="table-scroll">
          <table>
            <thead>
              <tr>
                <th>Cohort</th>
                <th>Carts</th>
                <th>Purchases</th>
                <th>Pending</th>
                <th>Observed conversion</th>
                <th>Revenue</th>
              </tr>
            </thead>

            <tbody>
              {data.map((item) => (
                <tr key={item.label}>
                  <td>{item.label}</td>
                  <td>{numberFormat(item.carts)}</td>
                  <td>
                    {numberFormat(item.purchases)}
                  </td>
                  <td>{item.pending}</td>
                  <td>
                    {percentage(
                      item.purchases,
                      item.carts,
                    )}%
                  </td>
                  <td>{currency(item.revenue)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <div className="two-column">
        {data.map((item) => (
          <section
            className="panel"
            key={item.label}
          >
            <h2>{item.label} revenue</h2>

            <strong className="large-value">
              {currency(item.revenue)}
            </strong>

            <p className="muted">
              Unconverted cart value:{' '}
              {currency(item.unconvertedValue)}
            </p>
          </section>
        ))}
      </div>
    </>
  )
}

function PipelineMonitoring() {
  return (
    <>
      <PageHeading
        title="Pipeline Monitoring"
        description="Recorded Lakeflow Jobs execution and recovery results."
      />

      <div className="notice success-notice">
        <CheckCircle2 size={20} />
        All five workflow tasks completed successfully.
        Historical execution snapshot; not live monitoring.
      </div>

      <div className="kpi-grid">
        <Kpi
          label="Bronze events"
          value={numberFormat(pipeline.bronzeEvents)}
          detail="Raw ingested events"
        />

        <Kpi
          label="Silver events"
          value={numberFormat(pipeline.silverEvents)}
          detail="Validated events"
        />

        <Kpi
          label="Rejected events"
          value={numberFormat(pipeline.rejectedEvents)}
          detail="Reconciliation passed"
        />

        <Kpi
          label="Successful tasks"
          value="5/5"
          detail="First complete execution"
        />

        <Kpi
          label="Execution duration"
          value="3m 41s"
          detail="Measured first run"
        />

        <Kpi
          label="Recovery"
          value="Passed"
          detail="Controlled failure repaired"
        />
      </div>

      <section className="panel">
        <h2>Workflow dependency graph</h2>

        <div className="pipeline-graph">
          {pipeline.tasks.map((task, index) => (
            <div
              className="pipeline-item"
              key={task.name}
            >
              <div className="pipeline-node">
                <CheckCircle2
                  className="success-text"
                  size={22}
                />

                <h3>{task.name}</h3>
                <p>{task.description}</p>

                <span className="status success">
                  Succeeded · {task.seconds}s
                </span>
              </div>

              {index < pipeline.tasks.length - 1 && (
                <ArrowRight
                  className="pipeline-arrow"
                  size={22}
                />
              )}
            </div>
          ))}
        </div>
      </section>

      <section className="panel">
        <h2>Execution history</h2>

        <div className="table-scroll">
          <table>
            <thead>
              <tr>
                <th>Execution</th>
                <th>Status</th>
                <th>Duration</th>
              </tr>
            </thead>

            <tbody>
              {executionHistory.map((run) => (
                <tr key={run.name}>
                  <td>{run.name}</td>

                  <td>
                    <span
                      className={`status ${
                        run.status === 'Succeeded'
                          ? 'success'
                          : 'failed'
                      }`}
                    >
                      {run.status}
                    </span>
                  </td>

                  <td>{run.duration}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      {apiRuns.length > 0 && (
        <section className="panel">
          <h2>Databricks operational audit log</h2>

          <div className="table-scroll">
            <table>
              <thead>
                <tr>
                  <th>Run ID</th>
                  <th>Completed</th>
                  <th>Status</th>
                  <th>Carts</th>
                  <th>Purchases</th>
                  <th>Revenue</th>
                </tr>
              </thead>

              <tbody>
                {apiRuns.map((run) => (
                  <tr key={run.runId}>
                    <td>{run.runId}</td>
                    <td>
                      {new Date(
                        run.completedAt,
                      ).toLocaleString('en-IN')}
                    </td>
                    <td>{run.status}</td>
                    <td>{run.totalCarts}</td>
                    <td>{run.purchases}</td>
                    <td>{currency(run.revenue)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}

      <div className="notice success-notice">
        <CheckCircle2 size={20} />
        Displayed snapshot:
        {' '}{numberFormat(pipeline.bronzeEvents)} events,
        {' '}{numberFormat(cohorts.all.carts)} carts,
        {' '}{numberFormat(cohorts.all.purchases)} purchases
        and {' '}{currency(cohorts.all.revenue)} revenue.
      </div>
    </>
  )
}

type JourneyStep =
  | 'idle'
  | 'cart'
  | 'checkout'
  | 'payment'
  | 'completed'
  | 'abandoned'

type EventCategory =
  | 'Order'
  | 'Logistics'
  | 'Dynamic Pricing'

interface DemoEvent {
  id: string
  cartId: string
  category: EventCategory
  name: string
  timestamp: string
  details: Record<string, string | number | boolean>
}

type EventInput = Pick<
  DemoEvent,
  'category' | 'name' | 'details'
>

function EventSimulator() {
  const [unitPrice, setUnitPrice] = useState(2500)
  const [quantity, setQuantity] = useState(1)
  const [shipping, setShipping] = useState(100)
  const [deliveryDays, setDeliveryDays] = useState(3)
  const [priceChange, setPriceChange] = useState(0)
  const [stock, setStock] = useState(true)

  const [paymentOutcome, setPaymentOutcome] =
    useState<'success' | 'declined'>('success')

  const [step, setStep] =
    useState<JourneyStep>('idle')

  const [cartId, setCartId] = useState('')
  const [events, setEvents] = useState<DemoEvent[]>([])

  const isActive = step !== 'idle'

  const isFinal =
    step === 'completed' ||
    step === 'abandoned'

  const adjustedPrice =
    unitPrice * (1 + priceChange / 100)

  const total =
    Math.round(
      (adjustedPrice * quantity + shipping) * 100,
    ) / 100

  const valid =
    Number.isFinite(total) &&
    unitPrice > 0 &&
    quantity >= 1 &&
    Number.isInteger(quantity) &&
    shipping >= 0 &&
    deliveryDays >= 1 &&
    Number.isInteger(deliveryDays) &&
    priceChange >= -100 &&
    priceChange <= 100

  function emit(
    inputs: EventInput[],
    currentCart = cartId,
  ) {
    const timestamp = new Date().toISOString()

    const nextEvents: DemoEvent[] = inputs.map(
      (event) => ({
        ...event,
        id: crypto.randomUUID(),
        cartId: currentCart,
        timestamp,
      }),
    )

    setEvents((previous) => [
      ...previous,
      ...nextEvents,
    ])
  }

  function createCart() {
    if (!valid || step !== 'idle') return

    const id = `DEMO-${crypto.randomUUID()}`

    setCartId(id)
    setStep('cart')

    emit(
      [
        {
          category: 'Order',
          name: 'Cart created',
          details: {
            unitPrice,
            quantity,
          },
        },
        {
          category: 'Dynamic Pricing',
          name: 'Price evaluated',
          details: {
            originalPrice: unitPrice,
            adjustedPrice,
            priceChange,
          },
        },
        {
          category: 'Logistics',
          name: 'Delivery evaluated',
          details: {
            shipping,
            deliveryDays,
            stock,
          },
        },
      ],
      id,
    )
  }

  function checkout() {
    if (step !== 'cart' || !stock) return

    emit([
      {
        category: 'Order',
        name: 'Checkout started',
        details: { total },
      },
    ])

    setStep('checkout')
  }

  function attemptPayment() {
    if (step !== 'checkout') return

    emit([
      {
        category: 'Order',
        name: 'Payment attempted',
        details: { total },
      },
      {
        category: 'Order',
        name:
          paymentOutcome === 'success'
            ? 'Payment approved'
            : 'Payment declined',
        details: { paymentOutcome },
      },
    ])

    setStep('payment')
  }

  function completePurchase() {
    if (
      step !== 'payment' ||
      paymentOutcome !== 'success'
    ) {
      return
    }

    emit([
      {
        category: 'Order',
        name: 'Purchase completed',
        details: { total },
      },
    ])

    setStep('completed')
  }

  function abandonCart() {
    if (!isActive || isFinal) return

    if (
      step === 'payment' &&
      paymentOutcome === 'success'
    ) {
      return
    }

    emit([
      {
        category: 'Order',
        name: 'Cart abandoned',
        details: {
          stage: step,
          total,
        },
      },
    ])

    setStep('abandoned')
  }

  function reset() {
    setStep('idle')
    setCartId('')
    setEvents([])
  }

  return (
    <>
      <PageHeading
        title="E-Commerce Event Simulator"
        description="Demonstrate how shopping journeys create business events."
      />

      <div className="notice">
        <AlertTriangle size={20} />
        Local simulation only. Events are not sent to
        Databricks and do not modify verified metrics.
      </div>

      <div className="two-column">
        <section className="panel">
          <h2>Configure customer journey</h2>

          <div className="form-grid">
            <label>
              Product price (INR)
              <input
                type="number"
                min="1"
                value={unitPrice}
                disabled={isActive}
                onChange={(e) =>
                  setUnitPrice(Number(e.target.value))
                }
              />
            </label>

            <label>
              Quantity
              <input
                type="number"
                min="1"
                step="1"
                value={quantity}
                disabled={isActive}
                onChange={(e) =>
                  setQuantity(Number(e.target.value))
                }
              />
            </label>

            <label>
              Shipping cost (INR)
              <input
                type="number"
                min="0"
                value={shipping}
                disabled={isActive}
                onChange={(e) =>
                  setShipping(Number(e.target.value))
                }
              />
            </label>

            <label>
              Delivery days
              <input
                type="number"
                min="1"
                step="1"
                value={deliveryDays}
                disabled={isActive}
                onChange={(e) =>
                  setDeliveryDays(
                    Number(e.target.value),
                  )
                }
              />
            </label>

            <label>
              Price adjustment (%)
              <input
                type="number"
                min="-100"
                max="100"
                value={priceChange}
                disabled={isActive}
                onChange={(e) =>
                  setPriceChange(
                    Number(e.target.value),
                  )
                }
              />
            </label>

            <label>
              Payment outcome
              <select
                value={paymentOutcome}
                disabled={isActive}
                onChange={(e) =>
                  setPaymentOutcome(
                    e.target.value as
                      | 'success'
                      | 'declined',
                  )
                }
              >
                <option value="success">
                  Successful
                </option>
                <option value="declined">
                  Declined
                </option>
              </select>
            </label>
          </div>

          <label className="checkbox-row">
            <input
              type="checkbox"
              checked={stock}
              disabled={isActive}
              onChange={(e) =>
                setStock(e.target.checked)
              }
            />
            Product in stock
          </label>

          <div className="metric-block highlighted">
            <span>Estimated checkout total</span>
            <strong>{currency(total)}</strong>
            <p>Includes shipping and price adjustment.</p>
          </div>

          {!valid && (
            <p className="error-text">
              Please enter valid prices, quantities
              and delivery settings.
            </p>
          )}

          <button
            className="button"
            disabled={step !== 'idle' || !valid}
            onClick={createCart}
          >
            <ShoppingCart size={18} />
            Create cart
          </button>
        </section>

        <section className="panel">
          <h2>Journey controls</h2>

          <div className="metric-block">
            <span>Current journey state</span>
            <strong className="journey-state">
              {step}
            </strong>
          </div>

          <div className="action-stack">
            <button
              className="button"
              disabled={step !== 'cart' || !stock}
              onClick={checkout}
            >
              Start checkout
            </button>

            <button
              className="button"
              disabled={step !== 'checkout'}
              onClick={attemptPayment}
            >
              Attempt payment
            </button>

            <button
              className="button"
              disabled={
                step !== 'payment' ||
                paymentOutcome !== 'success'
              }
              onClick={completePurchase}
            >
              Complete purchase
            </button>

            <button
              className="button danger"
              disabled={
                !isActive ||
                isFinal ||
                (
                  step === 'payment' &&
                  paymentOutcome === 'success'
                )
              }
              onClick={abandonCart}
            >
              Abandon cart
            </button>

            <button
              className="button secondary"
              onClick={reset}
            >
              <RotateCcw size={16} />
              Reset simulation
            </button>
          </div>

          {step === 'cart' && !stock && (
            <div className="notice">
              Checkout blocked because the product
              is out of stock. You may abandon
              this demonstration cart.
            </div>
          )}

          {step === 'payment' &&
            paymentOutcome === 'declined' && (
              <div className="notice">
                Simulated payment declined.
                Purchase completion is blocked.
              </div>
            )}

          {step === 'completed' && (
            <div className="notice success-notice">
              <CheckCircle2 size={18} />
              Simulated purchase successfully completed.
            </div>
          )}
        </section>
      </div>

      <section className="panel">
        <div className="heading-actions">
          <h2>Local event timeline</h2>

          <button
            className="button secondary"
            disabled={events.length === 0}
            onClick={() =>
              downloadFile(
                'commerceiq-demo-events.json',
                JSON.stringify(events, null, 2),
                'application/json',
              )
            }
          >
            <Download size={18} />
            Export JSON
          </button>
        </div>

        {events.length === 0 ? (
          <div className="empty-state">
            <Activity size={32} />
            <p>
              Create a cart to generate demonstration
              events.
            </p>
          </div>
        ) : (
          <div className="timeline">
            {events.map((event) => (
              <article
                className="timeline-event"
                key={event.id}
              >
                <div className="timeline-dot" />

                <div>
                  <span className="category-label">
                    {event.category}
                  </span>

                  <h3>{event.name}</h3>

                  <p>
                    {new Date(
                      event.timestamp,
                    ).toLocaleTimeString()}
                  </p>

                  <pre>
                    {JSON.stringify(
                      event.details,
                      null,
                      2,
                    )}
                  </pre>
                </div>
              </article>
            ))}
          </div>
        )}

        <p className="muted">
          Exported events are demonstration payloads,
          not yet the production ingestion schema.
        </p>
      </section>
    </>
  )
}

function Architecture() {
  const layers = [
    {
      title: 'Data sources',
      detail: 'Historical CSV and three streaming event categories',
    },
    {
      title: 'Unity Catalog managed volumes',
      detail: 'Landing storage, schemas, checkpoints and governance',
    },
    {
      title: 'Auto Loader and Structured Streaming',
      detail: 'Checkpointed incremental ingestion using AvailableNow',
    },
    {
      title: 'Bronze Delta tables',
      detail: 'Raw historical and streaming data',
    },
    {
      title: 'PySpark ETL',
      detail: 'Validation, deduplication and referential integrity',
    },
    {
      title: 'Silver Delta tables',
      detail: 'Validated, standardized business events',
    },
    {
      title: 'Gold Delta tables',
      detail: 'Integrated journeys and business aggregations',
    },
    {
      title: 'Star schema',
      detail: 'Six dimensions and one fact table',
    },
    {
      title: 'Conversion analytics',
      detail: '24-hour observation window and drop-off analysis',
    },
    {
      title: 'Databricks Dashboard',
      detail: 'Published business intelligence interface',
    },
  ]

  return (
    <>
      <PageHeading
        title="System Architecture"
        description="End-to-end CommerceIQ data engineering architecture."
      />

      <div className="two-column">
        <section className="panel">
          <h2>Databricks data flow</h2>

          <div className="architecture-flow">
            {layers.map((layer, index) => (
              <div
                className="architecture-step"
                key={layer.title}
              >
                <div className="architecture-node">
                  <Database size={20} />

                  <div>
                    <h3>{layer.title}</h3>
                    <p>{layer.detail}</p>
                  </div>
                </div>

                {index < layers.length - 1 && (
                  <ArrowDown
                    size={22}
                    className="architecture-arrow"
                  />
                )}
              </div>
            ))}
          </div>
        </section>

        <div>
          <section className="panel">
            <h2>Workflow orchestration</h2>

            <Workflow
              size={38}
              className="brand-icon"
            />

            <p>
              Lakeflow Jobs executes five dependent
              tasks covering ingestion, transformation,
              warehousing, analytics and quality monitoring.
            </p>

            <span className="status success">
              Verified execution and recovery
            </span>
          </section>

          <section className="panel">
            <h2>Web application</h2>

            <Layers
              size={38}
              className="brand-icon"
            />

            <p>
              React and TypeScript provide a
              presentation layer connected through
              a read-only FastAPI backend, with
              local snapshot fallback.
            </p>

            <span className="status pending">
              Read-only API with snapshot fallback
            </span>
          </section>

          <section className="panel">
            <h2>Engineering capabilities</h2>

            <ul className="feature-list">
              {[
                'Historical batch processing',
                'Incremental streaming',
                'Checkpoint recovery',
                'Delta Lake storage',
                'Medallion architecture',
                'Star schema',
                'Data quality monitoring',
                'Controlled failure repair',
              ].map((feature) => (
                <li key={feature}>
                  <CheckCircle2 size={17} />
                  {feature}
                </li>
              ))}
            </ul>
          </section>
        </div>
      </div>
    </>
  )
}

function AppShell() {
  const [cohort, setCohort] =
    useState<CohortKey>('all')

  const [menuOpen, setMenuOpen] =
    useState(false)

  const [apiInfo, setApiInfo] =
    useState<SnapshotInfo | null>(null)

  const [loading, setLoading] = useState(false)
  const [apiError, setApiError] = useState('')

  async function refreshData() {

    if (loading) return

    setLoading(true)
    setApiError('')

    try {
      const info = await refreshDatabricksData()
      setApiInfo(info)

    } catch (error) {
      setApiError(
        error instanceof Error
          ? error.message
          : 'Databricks API unavailable',
      )

    } finally {
      setLoading(false)
    }
  }

  return (
    <div className="app-shell">
      <aside
        className={`sidebar ${
          menuOpen ? 'sidebar-open' : ''
        }`}
      >
        <div className="brand">
          <div className="brand-mark">
            <Layers size={26} />
          </div>

          <div>
            <strong>CommerceIQ</strong>
            <span>Conversion Intelligence</span>
          </div>

          <button
            className="mobile-close"
            aria-label="Close navigation"
            onClick={() => setMenuOpen(false)}
          >
            <X size={22} />
          </button>
        </div>

        <nav aria-label="Main navigation">
          {navigation.map((item) => {
            const Icon = item.icon

            return (
              <NavLink
                key={item.path}
                to={item.path}
                end={item.path === '/'}
                className={({ isActive }) =>
                  `nav-link ${
                    isActive ? 'active' : ''
                  }`
                }
                onClick={() => setMenuOpen(false)}
              >
                <Icon size={20} />
                <span>{item.label}</span>
              </NavLink>
            )
          })}
        </nav>

        <div className="sidebar-footer">
          <span className="sidebar-status" />
          {apiInfo
            ? 'Databricks API snapshot'
            : 'Verified local snapshot'}

          <p>Refresh on demand through FastAPI.</p>
        </div>
      </aside>

      {menuOpen && (
        <button
          className="mobile-overlay"
          aria-label="Close navigation"
          onClick={() => setMenuOpen(false)}
        />
      )}

      <div className="workspace">
        <header className="topbar">
          <button
            className="menu-button"
            aria-label="Open navigation"
            aria-expanded={menuOpen}
            onClick={() => setMenuOpen(true)}
          >
            <Menu size={24} />
          </button>

          <div className="topbar-title">
            E-Commerce Conversion Intelligence
          </div>

          <div className="api-controls">
            <span className="snapshot-badge">
              <span />

              {apiError
                ? 'Offline snapshot'
                : apiInfo
                  ? 'Databricks API'
                  : 'Snapshot mode'}
            </span>

            <button
              className="button"
              disabled={loading}
              onClick={refreshData}
            >
              <RotateCcw size={16} />

              {loading
                ? 'Refreshing...'
                : 'Refresh Databricks'}
            </button>
          </div>
        </header>

        <main className="main-content">

          {loading && (
            <div className="notice">
              Retrieving Databricks data...
            </div>
          )}

          {apiError && (
            <div className="notice" role="alert">
              <AlertTriangle size={18} />
              Showing the last valid snapshot.
              {' '}{apiError}
            </div>
          )}

          {apiInfo && !apiError && (
            <div className="notice success-notice">
              <CheckCircle2 size={18} />
              Databricks data retrieved at{' '}
              {new Date(
                apiInfo.retrievedAt,
              ).toLocaleString('en-IN')}.
            </div>
          )}

          <Routes>
            <Route
              path="/"
              element={
                <Overview
                  cohort={cohort}
                  onChange={setCohort}
                />
              }
            />

            <Route
              path="/conversion"
              element={
                <Conversion
                  cohort={cohort}
                  onChange={setCohort}
                />
              }
            />

            <Route
              path="/analytics"
              element={<BusinessAnalytics />}
            />

            <Route
              path="/pipelines"
              element={<PipelineMonitoring />}
            />

            <Route
              path="/simulator"
              element={<EventSimulator />}
            />

            <Route
              path="/architecture"
              element={<Architecture />}
            />

            <Route
              path="*"
              element={<Navigate to="/" replace />}
            />
          </Routes>

          <footer className="main-footer">
            CommerceIQ · Educational data engineering project
            <span>
              Snapshot: {apiInfo
                ? new Date(
                    apiInfo.analysisAsOf,
                  ).toLocaleString('en-IN')
                : '17 December 2026, 05:43 IST'}
            </span>
          </footer>
        </main>
      </div>
    </div>
  )
}

export default function App() {
  return (
    <HashRouter>
      <AppShell />
    </HashRouter>
  )
}