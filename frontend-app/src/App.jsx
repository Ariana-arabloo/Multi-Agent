import {
  useCallback,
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

import { startNewProject } from './services/api';

import { useSSE } from './hooks/useSSE';


// وضعیت انتظار برای تصمیم انسان
const WAITING = 'Waiting_for_Human';


// تعریف گره‌های اولیه
const initialNodes = [
  {
    id: '1',
    position: { x: 250, y: 50 },

    data: {
      label: 'گره اول',
    },
  },

  {
    id: '2',
    position: { x: 100, y: 150 },

    data: {
      label: 'گره دوم',
    },
  },

  {
    id: '3',
    type: 'customAgent',
    position: { x: 250, y: 250 },

    data: {
      label: 'ایجنت جدید',
      status: 'idle',
    },
  },
];


// تعریف یال‌های اولیه
const initialEdges = [
  {
    id: 'edge-1-3',

    source: '1',
    target: '3',

    animated: false,

    data: {
      status: 'idle',
    },

    style: {
      stroke: '#94a3b8',
      strokeWidth: 2,
    },
  },
];


// تعریف انواع گره‌ها
const nodeTypes = {
  customAgent: CustomAgentNode,
};


// تعریف انواع یال‌ها
const edgeTypes = {
  default: ConflictEdge,
};


// به‌روزرسانی وضعیت پروژه
function updateProject(previous, event) {

  switch (event.type) {

    // بازیابی وضعیت از دیتابیس
    case 'PROJECT_STATE':

      return {
        status: event.status,

        conflict: event.status === WAITING
          ? event.conflict
          : null,
      };


    // دریافت رویداد توقف
    case 'ACTION_REQUIRED':

      if (
        previous.status === WAITING &&
        String(previous.conflict?.execution_state_id)
          === String(event.execution_state_id)
      ) {

        return previous;

      }

      return {
        status: WAITING,
        conflict: event,
      };


    // دریافت رویداد ازسرگیری
    case 'RESUMED':

      // جلوگیری از رفع اشتباه تعارض جدید
      if (
        previous.conflict &&
        String(previous.conflict.execution_state_id)
          !== String(event.execution_state_id)
      ) {

        return previous;

      }

      return {
        status: 'Running',
        conflict: null,
      };


    default:

      return previous;

  }

}


// اعمال اطلاعات تعارض روی یال مربوطه
function displayEdges(edges, conflict) {

  if (!conflict) {
    return edges;
  }

  return edges.map((edge) => {

    // تشخیص دقیق گره مبدا و مقصد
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


// نمایش نشانگر وضعیت پروژه
function ProjectStatusBadge({ status }) {

  if (status !== WAITING) {
    return null;
  }

  return (

    <div
      role="status"

      aria-live="polite"

      dir="rtl"

      data-testid="attention-badge"

      style={{
        display: 'inline-flex',
        alignItems: 'center',
        gap: '8px',

        padding: '9px 16px',

        backgroundColor: '#fef3c7',

        color: '#854d0e',

        border: '1px solid #facc15',

        borderRadius: '24px',

        fontSize: '14px',

        fontWeight: 'bold',

        whiteSpace: 'nowrap',
      }}
    >

      <span
        aria-hidden="true"
        style={{
          fontSize: '18px',
        }}
      >
        ⚠️
      </span>

      <span>
        نیاز به توجه شما
      </span>

    </div>

  );

}


// مدیریت بوم پروژه
function ProjectCanvas({
  projectId,
  isLoading,
  startError,
  onStartProject,
}) {

  const [nodes, setNodes, onNodesChange] =
    useNodesState(initialNodes);

  const [edges, setEdges, onEdgesChange] =
    useEdgesState(initialEdges);


  // نگهداری وضعیت پروژه و تعارض فعال
  const [projectState, setProjectState] = useState({

    status: projectId ? 'Loading' : 'idle',

    conflict: null,

  });


  // نگهداری شناسه تعارض انتخاب‌شده
  const [selectedConflictId, setSelectedConflictId] =
    useState(null);


  // محاسبه یال‌های قابل نمایش
  const visibleEdges = useMemo(() => {

    return displayEdges(
      edges,
      projectState.conflict
    );

  }, [edges, projectState.conflict]);


  // دریافت تعارض انتخاب‌شده برای پنل داوری
  const selectedConflictEdge = useMemo(() => {

    if (!selectedConflictId) {
      return null;
    }

    return visibleEdges.find(
      (edge) =>
        edge.selected &&
        edge.data?.status === 'conflict' &&
        edge.data.conflict.executionStateId
          === selectedConflictId
    ) ?? null;

  }, [visibleEdges, selectedConflictId]);


  // پردازش رویدادهای SSE و وضعیت بازیابی‌شده
  const handleSSEEvent = useCallback((event) => {

    switch (event.type) {

      case 'PROJECT_STATE':
      case 'ACTION_REQUIRED':
      case 'RESUMED':

        setProjectState((previous) =>
          updateProject(previous, event)
        );


        // پاک کردن انتخاب تعارض برطرف‌شده
        if (event.type === 'RESUMED') {

          setSelectedConflictId((current) =>

            current === String(event.execution_state_id)
              ? null
              : current

          );

        }


        // همگام‌سازی انتخاب با وضعیت ذخیره‌شده
        if (event.type === 'PROJECT_STATE') {

          setSelectedConflictId((current) =>

            current === String(
              event.conflict?.execution_state_id
            )
              ? current
              : null

          );

        }

        break;


      // مدیریت وضعیت گره‌ها
      default:

        if (event.node_id == null) {
          return;
        }

        setNodes((currentNodes) =>
          currentNodes.map((node) => {

            if (
              node.id !== String(event.node_id) ||
              node.data.status === event.status
            ) {

              return node;

            }

            return {
              ...node,

              data: {
                ...node.data,
                status: event.status,
              },
            };

          })
        );

        break;

    }

  }, [setNodes]);


  // اتصال به SSE پروژه
  const {
    connectionStatus,
    syncError,
  } = useSSE(
    projectId,
    handleSSEEvent
  );


  // ایجاد اتصال جدید بین گره‌ها
  const onConnect = useCallback((params) => {

    setEdges((currentEdges) =>

      addEdge(
        {
          ...params,

          animated: false,

          data: {
            status: 'idle',
          },

          style: {
            stroke: '#94a3b8',
            strokeWidth: 2,
          },
        },
        currentEdges
      )

    );

  }, [setEdges]);


  // انتخاب یال تعارض
  const handleEdgeClick = useCallback((_, edge) => {

    if (import.meta.env.DEV) {

      console.log('Selected edge:', edge);

      console.log(
        'Edge status:',
        edge.data?.status
      );

      console.log(
        'Conflict data:',
        edge.data?.conflict
      );

    }

    if (edge.data?.status !== 'conflict') {

      setSelectedConflictId(null);

      return;

    }

    setSelectedConflictId(
      edge.data.conflict.executionStateId
    );

    if (import.meta.env.DEV) {

      console.log('Conflict edge clicked:', {

        edgeId: edge.id,

        projectId,

        sourceNode: edge.source,

        targetNode: edge.target,

        executionStateId:
          edge.data.conflict.executionStateId,

        reason: edge.data.conflict.reason,

      });

    }

  }, [projectId]);


  // خروج از حالت انتخاب تعارض
  const handlePaneClick = useCallback(() => {

    setSelectedConflictId(null);

  }, []);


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
      <div
        style={{
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',

          padding: '15px 20px',

          backgroundColor: '#f8fafc',

          borderBottom: '1px solid #e2e8f0',

          gap: '15px',

          flexWrap: 'wrap',
        }}
      >

        {/* دکمه استارت و شناسه پروژه */}
        <div
          style={{
            display: 'flex',
            alignItems: 'center',
            gap: '20px',
            flexWrap: 'wrap',
          }}
        >

          <button
            onClick={onStartProject}

            disabled={isLoading}

            style={{
              padding: '10px 20px',

              cursor: isLoading ? 'wait' : 'pointer',

              backgroundColor: '#007bff',

              color: 'white',

              border: 'none',

              borderRadius: '5px',

              fontSize: '16px',
            }}
          >

            {isLoading
              ? 'در حال ساخت...'
              : '🚀 استارت پروژه'}

          </button>


          {projectId && (

            <span
              style={{
                fontWeight: 'bold',
                color: '#166534',
              }}
            >

              شناسه پروژه: {projectId}

            </span>

          )}

        </div>


        {/* نشانگر نیاز به توجه کاربر */}
        <ProjectStatusBadge
          status={projectState.status}
        />

      </div>


      {/* خطای ساخت پروژه */}
      {startError && (

        <div
          style={{
            padding: '10px',
            color: '#92400e',
            backgroundColor: '#fef3c7',
            textAlign: 'center',
          }}
        >

          {startError}

        </div>

      )}


      {/* وضعیت بازیابی اطلاعات */}
      {syncError && (

        <div
          style={{
            padding: '10px',
            color: '#92400e',
            backgroundColor: '#fef3c7',
            textAlign: 'center',
          }}
        >

          {syncError}

        </div>

      )}


      {/* وضعیت اتصال به سرور */}
      {(
        connectionStatus === 'reconnecting' ||
        connectionStatus === 'disconnected'
      ) && (

        <div
          style={{
            padding: '10px',
            color: '#92400e',
            backgroundColor: '#fef3c7',
            textAlign: 'center',
          }}
        >

          {connectionStatus === 'reconnecting'
            ? 'در حال اتصال مجدد به سرور...'
            : 'ارتباط با سرور برقرار نیست.'}

        </div>

      )}


      {/* بوم گرافیکی */}
      <div
        data-selected-conflict-edge={
          selectedConflictEdge?.id
        }

        data-project-status={
          projectState.status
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

          onEdgeClick={handleEdgeClick}

          onPaneClick={handlePaneClick}

          fitView
        >

          <Background />

          <Controls />

        </ReactFlow>

      </div>


      {/* محل اتصال پنل داوری در هفته ششم */}

    </div>

  );

}


// دریافت شناسه پروژه از URL
function getInitialProjectId() {

  const projectId = new URLSearchParams(
    window.location.search
  ).get('projectId');

  if (
    !projectId ||
    !/^[1-9]\d*$/.test(projectId)
  ) {

    return null;

  }

  return projectId;

}


// کامپوننت اصلی برنامه
function App() {

  const [projectId, setProjectId] = useState(
    getInitialProjectId
  );

  const [isLoading, setIsLoading] =
    useState(false);

  const [startError, setStartError] =
    useState('');


  // ساخت پروژه جدید
  const handleStartProject = async () => {

    setIsLoading(true);

    setStartError('');

    try {

      const result = await startNewProject({
        name: 'پروژه تستی من',
        budget: 5000.0,
      });

      if (!result.project_id) {

        throw new Error('Project ID is missing');

      }

      const newProjectId = String(
        result.project_id
      );

      // ذخیره شناسه پروژه در URL
      const url = new URL(window.location.href);

      url.searchParams.set(
        'projectId',
        newProjectId
      );

      window.history.replaceState(
        null,
        '',
        url.toString()
      );

      setProjectId(newProjectId);

    } catch (error) {

      console.error(
        'Project creation failed:',
        error
      );

      setStartError(
        'شروع پروژه با مشکل مواجه شد.'
      );

    } finally {

      setIsLoading(false);

    }

  };


  return (

    <ProjectCanvas
      key={projectId ?? 'no-project'}

      projectId={projectId}

      isLoading={isLoading}

      startError={startError}

      onStartProject={handleStartProject}
    />

  );

}


export default App;