import { useCallback, useState } from 'react';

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


// تعریف گره‌های اولیه بوم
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


// ثبت انواع گره‌ها
const nodeTypes = {
  customAgent: CustomAgentNode,
};


// ثبت کامپوننت سفارشی یال‌ها
const edgeTypes = {
  default: ConflictEdge,
};


// بازگرداندن وضعیت عادی یال
function clearConflict(edge) {

  if (
    edge.data?.status !== 'conflict' ||
    !edge.data.conflict
  ) {
    return edge;
  }

  const { conflict, ...data } = edge.data;

  // بازیابی وضعیت قبل از تعارض
  if (conflict.previousStatus === undefined) {

    delete data.status;

  } else {

    data.status = conflict.previousStatus;

  }

  return {
    ...edge,

    selected: false,

    data,
  };

}


// مدیریت تغییر وضعیت یک یال
function updateEdge(edge, event) {

  const id = String(event.execution_state_id);

  const current = edge.data?.conflict;


  // مدیریت رویداد ازسرگیری
  if (event.type === 'RESUMED') {

    return current?.executionStateId === id
      ? clearConflict(edge)
      : edge;

  }


  // بررسی گره مبدا، مقصد و رویداد تکراری
  if (
    edge.source !== String(event.source_node) ||
    edge.target !== String(event.target_node) ||
    current?.executionStateId === id
  ) {
    return edge;
  }


  // ثبت تعارض جدید
  return {
    ...edge,

    selected: false,

    data: {
      ...edge.data,

      status: 'conflict',

      conflict: {
        executionStateId: id,

        reason: event.reason,

        timestamp: event.timestamp,

        previousStatus: current
          ? current.previousStatus
          : edge.data?.status,
      },
    },
  };

}


// مدیریت بوم پروژه
function ProjectCanvas({ projectId }) {

  const [nodes, setNodes, onNodesChange] =
    useNodesState(initialNodes);

  const [edges, setEdges, onEdgesChange] =
    useEdgesState(initialEdges);


  // تشخیص تعارض انتخاب‌شده برای پنل داوری
  const selectedConflictEdge = edges.find(
    (edge) =>
      edge.selected &&
      edge.data?.status === 'conflict'
  ) ?? null;


  // مدیریت رویدادهای دریافتی از SSE
  const handleSSEEvent = useCallback((event) => {

    switch (event.type) {

      case 'ACTION_REQUIRED':
      case 'RESUMED':

        setEdges((currentEdges) => {

          let changed = false;

          const updatedEdges = currentEdges.map(
            (edge) => {

              const updatedEdge = updateEdge(
                edge,
                event
              );

              if (updatedEdge !== edge) {
                changed = true;
              }

              return updatedEdge;

            }
          );

          return changed
            ? updatedEdges
            : currentEdges;

        });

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

  }, [setEdges, setNodes]);


  // اتصال به SSE پروژه
  const { connectionStatus } = useSSE(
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


  // مدیریت کلیک روی یال یا آیکون هشدار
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


    // آماده‌سازی برای اتصال پنل داوری
    if (edge.data?.status === 'conflict') {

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

    }

  }, [projectId]);


  return (

    <>

      {/* نمایش وضعیت اتصال به سرور */}
      {connectionStatus === 'reconnecting' && (

        <div
          style={{
            padding: '10px',
            textAlign: 'center',
            backgroundColor: '#fef3c7',
            color: '#92400e',
          }}
        >
          در حال اتصال مجدد به سرور...
        </div>

      )}


      {connectionStatus === 'disconnected' && (

        <div
          style={{
            padding: '10px',
            textAlign: 'center',
            backgroundColor: '#fef3c7',
            color: '#92400e',
          }}
        >
          ارتباط با سرور برقرار نیست.
        </div>

      )}


      {/* بوم گرافیکی */}
      <div
        data-selected-conflict-edge={
          selectedConflictEdge?.id
        }

        style={{
          flex: 1,
          minHeight: 0,
        }}
      >

        <ReactFlow
          nodes={nodes}
          edges={edges}

          nodeTypes={nodeTypes}
          edgeTypes={edgeTypes}

          onNodesChange={onNodesChange}
          onEdgesChange={onEdgesChange}

          onConnect={onConnect}
          onEdgeClick={handleEdgeClick}

          fitView
        >

          <Background />

          <Controls />

        </ReactFlow>

      </div>


      {/* محل اتصال Mediation Panel در هفته ششم */}

    </>

  );

}


// کامپوننت اصلی برنامه
function App() {

  // دریافت شناسه پروژه از URL در محیط توسعه
  const [projectId, setProjectId] = useState(() => {

    if (!import.meta.env.DEV) {
      return null;
    }

    return new URLSearchParams(
      window.location.search
    ).get('projectId');

  });

  const [isLoading, setIsLoading] = useState(false);

  const [startError, setStartError] = useState('');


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

      setProjectId(String(result.project_id));

    } catch (error) {

      console.error('Project creation failed:', error);

      setStartError(
        'ارتباط با بک‌اند برقرار نشد.'
      );

    } finally {

      setIsLoading(false);

    }

  };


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
          padding: '15px',
          background: '#f8f9fa',
          borderBottom: '1px solid #ddd',
          display: 'flex',
          alignItems: 'center',
          gap: '20px',
          flexWrap: 'wrap',
        }}
      >

        <button
          onClick={handleStartProject}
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
              color: '#15803d',
            }}
          >
            شناسه پروژه: {projectId}
          </span>

        )}


        {startError && (

          <span
            style={{
              color: '#b91c1c',
            }}
          >
            {startError}
          </span>

        )}

      </div>


      {/* ساخت بوم مستقل برای هر پروژه */}
      <ProjectCanvas
        key={projectId ?? 'no-project'}
        projectId={projectId}
      />

    </div>

  );

}

export default App;