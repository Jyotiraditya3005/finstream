import { useState, useEffect, useCallback } from 'react'
import { api } from '../lib/api'

function usePoll(fetcher, interval = 15000) {
  const [data,    setData]    = useState(null)
  const [loading, setLoading] = useState(true)
  const [mock,    setMock]    = useState(false)

  const run = useCallback(async () => {
    const { data: d, mock: m } = await fetcher()
    setData(d)
    setMock(m)
    setLoading(false)
  }, [])

  useEffect(() => {
    run()
    const id = setInterval(run, interval)
    return () => clearInterval(id)
  }, [run, interval])

  return { data, loading, mock }
}

export function useGlobalSummary()    { return usePoll(api.globalSummary,    15000) }
export function usePipelineHealth()   { return usePoll(api.pipelineHealth,   10000) }
export function useRiskAccounts()     { return usePoll(api.riskAccounts,     30000) }
export function useVolumeTimeseries() { return usePoll(api.volumeTimeseries, 60000) }
