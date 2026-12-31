import {
  useCallback,
  useEffect,
  useMemo,
  useState,
} from 'react';

import {
  ReactFlow,
  Controls,
  Background,
  useNodesState,
  useEdgesState,
  addEdge,
} from '@xyflow/react';

import '@xyflow/react/dist/style.css';

import CustomAgentNode from './CustomAgentNode';

import ConflictEdge from './ConflictEdge';

import {
  BASE_URL,
  startNewProject,
} from './services/api';

import { useSSE } from './hooks/useSSE';

import {
  useMediationSocket,
} from './hooks/useMediationSocket';


// وضعیت انتظار برای داوری انسانی
const WAITING = 'Waiting_for_Human';


// تعریف انواع گره‌ها
const nodeTypes = {
  customAgent: CustomAgentNode,
};


// تعریف انواع یال‌ها
const edgeTypes = {
  default: ConflictEdge,
};


// گره‌های اولیه بوم
const initialNodes = [

  {
    id: '1',

    position: {
      x: 250,
      y: 50,
    },

    data: {
      label: 'گره اول',
    },
  },

  {
    id: '2',

    position: {
      x: 100,
      y: 150,
    },

    data: {
      label: 'گره دوم',
    },
  },

  {
    id: '3',

    type: 'customAgent',

    position: {
      x: 250,
      y: 250,
    },

    data: {
      label: 'ایجنت جدید',
      status: 'idle',
    },
  },

];


// تنظیمات پیش‌فرض یال‌ها
const edgeDefaults = {

  animated: false,

  data: {
    status: 'idle',
  },

  style: {
    stroke: '#94a3b8',
    strokeWidth: 2,
  },

};


// یال‌های اولیه
const initialEdges = [

  {
    ...edgeDefaults,

    id: 'edge-1-3',

    source: '1',

    target: '3',
  },

];


// استایل مشترک پیام‌های وضعیت
const notice = {

  padding: 10,

  background: '#fef3c7',

  color: '#854d0e',

  textAlign: 'center',

};


// نمایش تعارض روی یال مربوطه
function displayEdges(
  edges,
  conflict
) {

  if (!conflict) {
    return edges;
  }

  return edges.map((edge) => {

    if (
      edge.source !== String(conflict.source_node) ||
      edge.target !== String(conflict.target_node)
    ) {
      return edge;
    }

    return {

      ...edge,

      data: {

        ...edge.data,

        status: 'conflict',

        conflict: {

          executionStateId: String(
            conflict.execution_state_id
          ),

          reason: conflict.reason,

          timestamp: conflict.timestamp,

          previousStatus: edge.data?.status,

        },

      },

    };

  });

}


// مدیریت تغییر وضعیت پروژه
function updateProject(
  prev,
  event
) {

  const old = Number(
    prev.conflict?.execution_state_id || 0
  );


  // ادامه اجرای Workflow
  if (event.type === 'RESUMED') {

    const id = Number(
      event.execution_state_id
    );

    // جلوگیری از پردازش رویداد فریز قدیمی
    if (
      id < old ||
      id < prev.closed
    ) {
      return prev;
    }

    return {

      status: 'Running',

      conflict: null,

      closed: Math.max(
        id,
        prev.closed
      ),

    };

  }


  // وضعیت پروژه در حالت عادی
  if (event.status !== WAITING) {

    return {

      status: event.status,

      conflict: null,

      closed: Math.max(
        prev.closed,
        old
      ),

    };

  }


  // دریافت تعارض از SSE یا وضعیت ذخیره‌شده
  const conflict = (
    event.type === 'ACTION_REQUIRED'
      ? event
      : event.conflict
  );

  const id = Number(
    conflict?.execution_state_id
  );


  // جلوگیری از باز شدن مجدد داوری قبلی
  if (
    !id ||
    id <= prev.closed ||
    id < old
  ) {
    return prev;
  }

  return {

    ...prev,

    status: WAITING,

    conflict,

  };

}


// پنل ساده داوری انسانی
function MediationPanel({
  projectId,
  snapshotId,
}) {

  const [summary, setSummary] =
    useState(null);

  const [error, setError] =
    useState('');

  const [busy, setBusy] =
    useState(false);

  const [reload, setReload] =
    useState(0);


  const base =
    BASE_URL + '/projects/' + projectId;


  // دریافت خلاصه تعارض
  useEffect(() => {

    const controller = new AbortController();

    async function load() {

      try {

        const res = await fetch(
          base + '/conflict-summary',
          {
            signal: controller.signal,

            cache: 'no-store',
          }
        );

        if (res.status !== 200) {

          throw new Error();

        }

        const result = await res.json();

        if (
          String(result.execution_state_id)
            !== snapshotId ||

          !result.conflict_summary
        ) {

          throw new Error();

        }

        if (!controller.signal.aborted) {

          setSummary(
            result.conflict_summary
          );

        }

      } catch {

        if (!controller.signal.aborted) {

          setError(
            'خلاصه در دسترس نیست.'
          );

        }

      }

    }

    void load();

    return () => controller.abort();

  }, [
    base,
    snapshotId,
    reload,
  ]);


  // ثبت دستور دستی از طریق API قبلی
  async function submit(e) {

    e.preventDefault();

    if (busy) return;

    const text = new FormData(
      e.currentTarget
    ).get('instruction').trim();

    if (!text) return;

    setBusy(true);

    setError('');

    try {

      const res = await fetch(
        base + '/mediate',
        {

          method: 'POST',

          headers: {

            'Content-Type': 'application/json',

            'X-Execution-State-Id': snapshotId,

          },

          body: JSON.stringify({

            action: 'manual_prompt',

            manual_instruction: text,

          }),

        }
      );

      // تصمیم قبلاً توسط کاربر دیگری ثبت شده
      if (res.status === 409) {

        setError(
          'وضعیت داوری تغییر کرده. منتظر به‌روزرسانی پروژه هستیم.'
        );

        return;

      }

      if (res.status !== 202) {

        throw new Error();

      }

      // بسته شدن پنل توسط WebSocket یا SSE انجام می‌شود

    } catch {

      setBusy(false);

      setError(
        'ثبت تصمیم تأیید نشد. وضعیت پروژه را بررسی کنید.'
      );

    }

  }


  return (

    <aside

      dir="rtl"

      data-testid="mediation-panel"

      style={{
        padding: 16,
        background: '#fff7ed',
        color: '#422006',
        maxHeight: '40vh',
        overflow: 'auto',
      }}

    >

      <strong role="alert">

        پنل داوری باز شد

      </strong>


      {summary && (

        <p>

          {summary.one_line_summary}

        </p>

      )}


      {error && (

        <p role="status">

          {error}

        </p>

      )}


      {!summary && error && (

        <button

          onClick={() => {

            setError('');

            setReload(
              (n) => n + 1
            );

          }}

        >

          تلاش مجدد

        </button>

      )}


      <form onSubmit={submit}>

        <input

          required

          name="instruction"

          disabled={busy}

          aria-label="دستور داوری"

          placeholder="دستور داوری"

          style={{
            padding: 8,
          }}

        />


        <button

          disabled={busy}

          style={{
            padding: 8,
          }}

        >

          {busy
            ? 'در انتظار نتیجه…'
            : 'ارسال دستور'}

        </button>

      </form>

    </aside>

  );

}


// مدیریت بوم پروژه
function ProjectCanvas({
  projectId,
  isLoading,
  startError,
  onStartProject,
}) {

  const [
    nodes,
    setNodes,
    onNodesChange,
  ] = useNodesState(initialNodes);


  const [
    edges,
    setEdges,
    onEdgesChange,
  ] = useEdgesState(initialEdges);


  // وضعیت پروژه و آخرین فریز بسته‌شده
  const [state, setState] = useState({

    status: projectId
      ? 'Loading'
      : 'idle',

    conflict: null,

    closed: 0,

  });


  const [selected, setSelected] =
    useState(null);

  const [alertId, setAlertId] =
    useState(null);

  const [wsError, setWsError] =
    useState(null);


  // شناسه فریز فعال
  const sid = String(
    state.conflict?.execution_state_id ?? ''
  );


  // شرط اصلی فعال شدن WebSocket
  const enabled = (
    state.status === WAITING &&
    !!sid
  );


  // مدیریت رویدادهای قبلی SSE
  const onEvent = useCallback((event) => {

    if (
      [
        'PROJECT_STATE',
        'ACTION_REQUIRED',
        'RESUMED',
      ].includes(event.type)
    ) {

      setState((prev) =>
        updateProject(prev, event)
      );

      return;

    }


    // به‌روزرسانی وضعیت گره‌ها
    if (event.node_id == null) {
      return;
    }

    setNodes((list) =>

      list.map((node) =>

        node.id === String(event.node_id) &&
        node.data.status !== event.status

          ? {

              ...node,

              data: {

                ...node.data,

                status: event.status,

              },

            }

          : node

      )

    );

  }, [setNodes]);


  // اتصال SSE قبلی پروژه
  const {

    connectionStatus,

    syncError,

  } = useSSE(
    projectId,
    onEvent
  );


  // اتصال اختصاصی WebSocket داوری
  useMediationSocket({

    projectId,

    executionStateId: sid,

    enabled,


    // نمایش پنل هنگام دریافت هشدار
    onAlert: (id) => {

      setAlertId(id);

    },


    // مدیریت خطای ارتباط
    onError: (id, text) => {

      setWsError({
        sid: id,
        text,
      });

    },


    // همگام‌سازی بعد از قطع غیرمنتظره
    onSync: (id, result) => {

      if (sid === id) {

        onEvent({

          ...result,

          type: 'PROJECT_STATE',

        });

      }

    },


    // بستن پنل بعد از حل تعارض
    onEnd: (id) => {

      setState((prev) => {

        if (
          String(
            prev.conflict?.execution_state_id
          ) !== id
        ) {
          return prev;
        }

        return {

          status: 'Syncing',

          conflict: null,

          closed: Math.max(
            prev.closed,
            Number(id)
          ),

        };

      });

    },

  });


  // محاسبه یال‌های قابل نمایش
  const visibleEdges = useMemo(() => {

    return displayEdges(
      edges,
      state.conflict
    );

  }, [
    edges,
    state.conflict,
  ]);


  // دریافت یال تعارض انتخاب‌شده
  const selectedEdge = visibleEdges.find(

    (edge) =>

      edge.selected &&

      edge.data?.status === 'conflict' &&

      edge.data.conflict.executionStateId
        === selected

  );


  // ایجاد اتصال جدید بین گره‌ها
  const onConnect = useCallback((params) => {

    setEdges((list) =>

      addEdge(
        {
          ...params,
          ...edgeDefaults,
        },
        list
      )

    );

  }, [setEdges]);


  return (

    <div

      style={{
        width: '100vw',
        height: '100vh',
        display: 'flex',
        flexDirection: 'column',
      }}

    >

      {/* هدر پروژه */}

      <header

        style={{
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          padding: '15px 20px',
          background: '#f8fafc',
          flexWrap: 'wrap',
          gap: 15,
        }}

      >

        <button

          onClick={onStartProject}

          disabled={isLoading}

          style={{
            padding: '10px 20px',
            background: '#007bff',
            color: 'white',
            border: 0,
            borderRadius: 5,
          }}

        >

          {isLoading
            ? 'در حال ساخت...'
            : '🚀 استارت پروژه'}

        </button>


        {projectId && (

          <strong

            style={{
              color: '#166534',
            }}

          >

            شناسه پروژه: {projectId}

          </strong>

        )}


        {/* نشانگر نیاز به داوری */}

        {enabled && (

          <strong

            role="status"

            dir="rtl"

            data-testid="attention-badge"

            style={{
              ...notice,
              borderRadius: 24,
            }}

          >

            ⚠️ نیاز به توجه شما

          </strong>

        )}

      </header>


      {/* خطای ساخت پروژه */}

      {startError && (

        <div style={notice}>

          {startError}

        </div>

      )}


      {/* خطای بازیابی وضعیت */}

      {syncError && (

        <div style={notice}>

          {syncError}

        </div>

      )}


      {/* اتصال مجدد SSE */}

      {connectionStatus === 'reconnecting' && (

        <div style={notice}>

          در حال اتصال مجدد به سرور...

        </div>

      )}


      {connectionStatus === 'disconnected' && (

        <div style={notice}>

          ارتباط با سرور برقرار نیست.

        </div>

      )}


      {/* خطای WebSocket */}

      {enabled &&
        wsError?.sid === sid &&
        wsError.text && (

          <div style={notice}>

            {wsError.text}

          </div>

        )}


      {/* نمایش پنل داوری بعد از دریافت هشدار */}

      {enabled && alertId === sid && (

        <MediationPanel

          key={sid}

          projectId={projectId}

          snapshotId={sid}

        />

      )}


      {/* بوم گرافیکی */}

      <div

        data-selected-conflict-edge={
          selectedEdge?.id
        }

        data-project-status={
          state.status
        }

        style={{
          flex: 1,
          minHeight: 0,
        }}

      >

        <ReactFlow

          nodes={nodes}

          edges={visibleEdges}

          nodeTypes={nodeTypes}

          edgeTypes={edgeTypes}

          onNodesChange={onNodesChange}

          onEdgesChange={onEdgesChange}

          onConnect={onConnect}

          onEdgeClick={(_, edge) =>

            setSelected(
              edge.data?.conflict?.executionStateId
                ?? null
            )

          }

          onPaneClick={() =>
            setSelected(null)
          }

          fitView

        >

          <Background />

          <Controls />

        </ReactFlow>

      </div>

    </div>

  );

}


// کامپوننت اصلی برنامه
export default function App() {

  // دریافت شناسه پروژه از URL
  const [projectId, setProjectId] = useState(() => {

    const id = new URLSearchParams(
      window.location.search
    ).get('projectId');

    return /^[1-9]\d*$/.test(id ?? '')
      ? id
      : null;

  });


  const [loading, setLoading] =
    useState(false);

  const [error, setError] =
    useState('');


  // ساخت پروژه جدید
  async function start() {

    setLoading(true);

    setError('');

    try {

      const result = await startNewProject({

        name: 'پروژه تستی من',

        budget: 5000,

      });

      if (!result.project_id) {

        throw new Error();

      }

      const id = String(
        result.project_id
      );

      // ذخیره شناسه پروژه در URL
      const url = new URL(
        window.location.href
      );

      url.searchParams.set(
        'projectId',
        id
      );

      window.history.replaceState(
        null,
        '',
        url
      );

      setProjectId(id);

    } catch {

      setError(
        'شروع پروژه با مشکل مواجه شد.'
      );

    } finally {

      setLoading(false);

    }

  }


  return (

    <ProjectCanvas

      key={projectId ?? 'no-project'}

      projectId={projectId}

      isLoading={loading}

      startError={error}

      onStartProject={start}

    />

  );

}