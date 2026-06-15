import { Routes, Route } from 'react-router-dom'
import Sidebar from './components/Sidebar'
import Overview from './pages/Overview'
import { VolumePage, RiskPage, PipelinePage } from './pages/Pages'

export default function App() {
  return (
    <div className="flex h-screen overflow-hidden noise-bg">
      <Sidebar />
      <main className="flex-1 overflow-y-auto p-6">
        <Routes>
          <Route path="/"         element={<Overview />} />
          <Route path="/volume"   element={<VolumePage />} />
          <Route path="/risk"     element={<RiskPage />} />
          <Route path="/pipeline" element={<PipelinePage />} />
        </Routes>
      </main>
    </div>
  )
}
