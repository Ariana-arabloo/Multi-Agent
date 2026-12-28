import { memo } from 'react';

import {
  BaseEdge,
  BezierEdge,
  EdgeLabelRenderer,
  getBezierPath,
} from '@xyflow/react';

import './ConflictEdge.css';


// کامپوننت سفارشی نمایش یال
function ConflictEdge(props) {

  const {
    id,
    source,
    target,
    data,
    style,
    selected,
    markerStart,
    markerEnd,
  } = props;


  // نمایش یال عادی در صورت نبود تعارض
  if (data?.status !== 'conflict') {

    return <BezierEdge {...props} />;

  }


  // محاسبه مسیر و نقطه مرکزی یال
  const [edgePath, labelX, labelY] = getBezierPath({
    ...props,
    curvature: props.pathOptions?.curvature,
  });


  return (

    <>

      {/* رسم یال زرد چشمک‌زن */}
      <BaseEdge
        id={id}
        path={edgePath}
        markerStart={markerStart}
        markerEnd={markerEnd}
        className="conflict-line"
        interactionWidth={24}
        style={{
          ...style,
          stroke: '#eab308',
          strokeWidth: 3,
        }}
      />


      {/* نمایش آیکون هشدار در مرکز یال */}
      <EdgeLabelRenderer>

        <button
          type="button"

          className="conflict-warning nodrag nopan"

          style={{
            transform: `
              translate(-50%, -50%)
              translate(${labelX}px, ${labelY}px)
            `,
          }}

          title="این تعارض به تصمیم شما نیاز دارد"

          aria-label={`بررسی تعارض بین گره ${source} و ${target}`}

          aria-pressed={Boolean(selected)}
        >

          <svg
            width="22"
            height="22"
            viewBox="0 0 24 24"
            fill="none"
            aria-hidden="true"
          >

            {/* بدنه مثلث هشدار */}
            <path
              d="M12 3L22 20H2L12 3Z"
              fill="#facc15"
              stroke="#854d0e"
              strokeWidth="1.8"
              strokeLinejoin="round"
            />

            {/* علامت تعجب */}
            <path
              d="M12 9V13"
              stroke="#422006"
              strokeWidth="2.2"
              strokeLinecap="round"
            />

            <circle
              cx="12"
              cy="16.5"
              r="1.2"
              fill="#422006"
            />

          </svg>

        </button>

      </EdgeLabelRenderer>

    </>

  );

}


export default memo(ConflictEdge);