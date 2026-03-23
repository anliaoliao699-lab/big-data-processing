#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
论文图表绘制脚本
基于Hadoop MapReduce的社交网络好友推荐算法

作者：shiweihan, zhaoyuxi
日期：2025年12月

图表要求：
- 中文使用宋体六号
- 英文使用Times New Roman
- 彩色淡色配色
- 适合双栏论文
"""

import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch, Circle, Rectangle, Polygon
from matplotlib.patches import ArrowStyle
import numpy as np
import os

# ============================================================
# 全局字体配置
# ============================================================
import matplotlib.font_manager as fm

# 刷新字体缓存
try:
    fm.fontManager.addfont('/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc')
except:
    pass

plt.rcParams['font.sans-serif'] = ['WenQuanYi Micro Hei', 'Noto Sans CJK SC', 'Noto Serif CJK SC', 'DejaVu Sans']
plt.rcParams['font.family'] = 'sans-serif'
plt.rcParams['axes.unicode_minus'] = False
plt.rcParams['mathtext.fontset'] = 'stix'
plt.rcParams['font.size'] = 9  # 六号字约7.5pt，这里用9pt保证清晰

# 双栏论文单栏宽度约3.5英寸
SINGLE_COL_WIDTH = 3.5
DOUBLE_COL_WIDTH = 7.0

# 输出目录
OUTPUT_DIR = 'C:\\Users\\24191\\Desktop\\大数据处理'

# 淡色配色方案
COLORS = {
    'blue': '#6BAED6',
    'green': '#74C476', 
    'orange': '#FD8D3C',
    'purple': '#9E9AC8',
    'red': '#FB6A4A',
    'yellow': '#FED976',
    'gray': '#BDBDBD',
    'dark_blue': '#2171B5',
    'dark_green': '#238B45',
    'light_blue': '#C6DBEF',
    'light_green': '#C7E9C0',
    'light_orange': '#FDD0A2',
}


def save_fig(name):
    """保存图片"""
    plt.savefig(os.path.join(OUTPUT_DIR, f'{name}.png'), dpi=300, bbox_inches='tight',
                facecolor='white', edgecolor='none')
    plt.savefig(os.path.join(OUTPUT_DIR, f'{name}.pdf'), bbox_inches='tight',
                facecolor='white', edgecolor='none')
    plt.close()
    print(f"{name} 已保存")


# ============================================================
# 图1：社交网络好友推荐应用场景示意图
# ============================================================
def plot_figure1():
    """图1：社交网络好友推荐应用场景"""
    fig, ax = plt.subplots(figsize=(SINGLE_COL_WIDTH, 2.5))
    ax.set_xlim(0, 10)
    ax.set_ylim(0, 6)
    ax.axis('off')
    
    # 绘制用户节点
    users = {
        '0': (1.5, 4.5),
        '1': (4, 5),
        '2': (3, 3.5),
        '3': (1, 2.5),
        '4': (5.5, 2.5),
        '5': (7.5, 4.5),
        '6': (8, 2.5)
    }
    
    friends = [
        ('0', '1'), ('0', '2'), ('0', '3'),
        ('1', '2'), ('1', '3'), ('1', '4'), ('1', '5'), ('1', '6'),
        ('2', '4'),
        ('3', '4'),
    ]
    
    # 推荐关系（虚线）
    recommendations = [
        ('0', '4'), ('0', '5'),
        ('2', '3'), ('2', '5'),
        ('3', '5'),
        ('4', '5'),
    ]
    
    # 绘制已有好友关系
    for u1, u2 in friends:
        x1, y1 = users[u1]
        x2, y2 = users[u2]
        ax.plot([x1, x2], [y1, y2], 'k-', linewidth=1.5, zorder=1)
    
    # 绘制推荐关系
    for u1, u2 in recommendations:
        x1, y1 = users[u1]
        x2, y2 = users[u2]
        ax.plot([x1, x2], [y1, y2], '--', color=COLORS['orange'], linewidth=2, zorder=1)
    
    # 绘制用户节点
    for name, (x, y) in users.items():
        circle = Circle((x, y), 0.4, facecolor=COLORS['blue'], edgecolor='#2171B5', linewidth=1.5, zorder=2)
        ax.add_patch(circle)
        ax.text(x, y, name, ha='center', va='center', fontsize=10, fontweight='bold', color='white', zorder=3)
    
    # 图例
    from matplotlib.lines import Line2D
    legend_elements = [
        Line2D([0], [0], color='black', linewidth=1.5, label='已有好友关系'),
        Line2D([0], [0], color=COLORS['orange'], linewidth=2, linestyle='--', label='推荐建立关系')
    ]
    ax.legend(handles=legend_elements, loc='lower center', ncol=2, fontsize=8, frameon=False)
    
    plt.tight_layout()
    save_fig('fig1_application_scenario')


# ============================================================
# 图2：社交网络图示例
# ============================================================
def plot_figure2():
    """图2：社交网络图示例（7节点测试数据）"""
    fig, ax = plt.subplots(figsize=(SINGLE_COL_WIDTH, 2.8))
    ax.set_xlim(-0.5, 6.5)
    ax.set_ylim(-0.5, 4)
    ax.axis('off')
    
    # 节点位置
    nodes = {
        0: (1, 3), 1: (3, 3.5), 2: (2, 1.5),
        3: (0.5, 1.5), 4: (3.5, 1.5), 5: (5, 3), 6: (6, 1.5)
    }
    
    # 好友关系边
    edges = [(0,1), (0,2), (0,3), (1,2), (1,3), (1,4), (1,5), (2,4), (3,4), (5,6)]
    
    # 绘制边
    for u, v in edges:
        x1, y1 = nodes[u]
        x2, y2 = nodes[v]
        ax.plot([x1, x2], [y1, y2], '-', color=COLORS['gray'], linewidth=1.5, zorder=1)
    
    # 绘制节点
    for node_id, (x, y) in nodes.items():
        circle = Circle((x, y), 0.3, facecolor=COLORS['green'], edgecolor=COLORS['dark_green'], 
                        linewidth=1.5, zorder=2)
        ax.add_patch(circle)
        ax.text(x, y, str(node_id), ha='center', va='center', fontsize=10, 
                fontweight='bold', color='white', zorder=3)
    
    # 标注推荐关系
    rec_pairs = [(0, 4), (2, 3)]
    for u, v in rec_pairs:
        x1, y1 = nodes[u]
        x2, y2 = nodes[v]
        ax.annotate('', xy=(x2, y2), xytext=(x1, y1),
                   arrowprops=dict(arrowstyle='->', color=COLORS['orange'], 
                                  lw=2, linestyle='--', connectionstyle='arc3,rad=0.2'))
    
    # 添加说明文字
    ax.text(3, -0.2, '节点: 用户    实线: 好友关系    虚线箭头: 推荐', 
            ha='center', fontsize=8, style='italic')
    
    plt.tight_layout()
    save_fig('fig2_network_example')


# ============================================================
# 图3：MapReduce数据流图 (修复版)
# ============================================================
def plot_figure3():
    """图3：MapReduce数据流图 - 修复输出结果方框显示不全"""
    fig, ax = plt.subplots(figsize=(DOUBLE_COL_WIDTH, 2.8))
    ax.set_xlim(-0.5, 15)
    ax.set_ylim(0, 5.5)
    ax.axis('off')
    
    # 定义各阶段的位置和大小
    stages = [
        {'name': '输入数据', 'x': 0.3, 'color': COLORS['light_blue'], 'desc': 'HDFS'},
        {'name': 'Map', 'x': 2.8, 'color': COLORS['blue'], 'desc': '生成候选对'},
        {'name': 'Combiner', 'x': 5.3, 'color': COLORS['green'], 'desc': '本地聚合'},
        {'name': 'Shuffle', 'x': 7.8, 'color': COLORS['yellow'], 'desc': '分区排序'},
        {'name': 'Reduce', 'x': 10.3, 'color': COLORS['orange'], 'desc': '统计输出'},
        {'name': '输出结果', 'x': 12.8, 'color': COLORS['light_green'], 'desc': 'HDFS'},
    ]
    
    box_width = 1.8
    box_height = 2.0
    y_center = 2.5
    
    # 绘制各阶段方框
    for stage in stages:
        rect = FancyBboxPatch((stage['x'], y_center - box_height/2), box_width, box_height,
                              boxstyle="round,pad=0.05,rounding_size=0.15",
                              facecolor=stage['color'], edgecolor='#333333', linewidth=1.5)
        ax.add_patch(rect)
        ax.text(stage['x'] + box_width/2, y_center + 0.2, stage['name'], 
                ha='center', va='center', fontsize=9, fontweight='bold')
        ax.text(stage['x'] + box_width/2, y_center - 0.4, stage['desc'], 
                ha='center', va='center', fontsize=7, color='#555555')
    
    # 绘制箭头
    arrow_y = y_center
    for i in range(len(stages) - 1):
        start_x = stages[i]['x'] + box_width
        end_x = stages[i+1]['x']
        ax.annotate('', xy=(end_x - 0.05, arrow_y), xytext=(start_x + 0.05, arrow_y),
                   arrowprops=dict(arrowstyle='->', color='#333333', lw=1.5))
    
    # 添加数据量标注
    data_labels = [
        (stages[0]['x'] + box_width/2, 4.8, '49,995条'),
        (stages[1]['x'] + box_width/2, 4.8, '23,570,682条'),
        (stages[2]['x'] + box_width/2, 4.8, '29,022,673条'),
        (stages[3]['x'] + box_width/2, 4.8, '12,715,792条'),
        (stages[5]['x'] + box_width/2, 4.8, '49,023条'),
    ]
    for x, y, label in data_labels:
        ax.text(x, y, label, ha='center', fontsize=7, color=COLORS['dark_blue'])
    
    plt.tight_layout()
    save_fig('fig3_mapreduce_dataflow')


# ============================================================
# 图4：Writable序列化格式结构图
# ============================================================
def plot_figure4():
    """图4：Writable序列化格式"""
    fig, ax = plt.subplots(figsize=(SINGLE_COL_WIDTH, 2.2))
    ax.set_xlim(0, 10)
    ax.set_ylim(0, 5)
    ax.axis('off')
    
    # FriendCountWritable结构
    fields = [
        {'name': 'user\n(long, 8字节)', 'width': 2, 'color': COLORS['blue']},
        {'name': 'isDirectFriend\n(boolean, 1字节)', 'width': 2.2, 'color': COLORS['green']},
        {'name': 'length\n(int, 4字节)', 'width': 1.8, 'color': COLORS['yellow']},
        {'name': 'mutualFriends[]\n(long[], 8×n字节)', 'width': 3, 'color': COLORS['orange']},
    ]
    
    x_start = 0.5
    y_pos = 3
    height = 1.2
    
    for field in fields:
        rect = FancyBboxPatch((x_start, y_pos), field['width'], height,
                              boxstyle="round,pad=0.02,rounding_size=0.1",
                              facecolor=field['color'], edgecolor='#333333', linewidth=1)
        ax.add_patch(rect)
        ax.text(x_start + field['width']/2, y_pos + height/2, field['name'],
                ha='center', va='center', fontsize=7, fontweight='bold')
        x_start += field['width'] + 0.1
    
    # 标题
    ax.text(5, 4.6, 'FriendCountWritable 序列化结构', ha='center', fontsize=9, fontweight='bold')
    
    # 添加说明
    ax.text(5, 1.5, '支持批量传输: 单条记录可携带多个共同好友ID', 
            ha='center', fontsize=8, style='italic', color='#555555')
    ax.text(5, 0.9, '优势: 减少序列化次数，降低网络传输开销', 
            ha='center', fontsize=8, style='italic', color='#555555')
    
    plt.tight_layout()
    save_fig('fig4_writable_structure')


# ============================================================
# 图5：Combiner优化示意图 (修复版 - 减少留白，对称布局)
# ============================================================
def plot_figure5():
    """图5：Combiner优化示意图 - 修复留白和对称问题"""
    fig, axes = plt.subplots(1, 2, figsize=(DOUBLE_COL_WIDTH, 2.6))
    
    # ========== 左图：无Combiner ==========
    ax1 = axes[0]
    ax1.set_xlim(0, 6)
    ax1.set_ylim(0, 6)
    ax1.axis('off')
    ax1.set_title('(a) 无Combiner', fontsize=9, fontweight='bold', pad=5)
    
    # Map输出记录
    map_records = ['<1, (2, [0])>', '<1, (3, [0])>', '<2, (1, [0])>', 
                   '<2, (3, [0])>', '<3, (1, [0])>', '<3, (2, [0])>']
    
    # 左侧：Map输出
    ax1.text(1.2, 5.6, 'Map输出', ha='center', fontsize=8, fontweight='bold')
    for i, rec in enumerate(map_records):
        rect = FancyBboxPatch((0.1, 4.8 - i*0.7), 2.2, 0.55, boxstyle="round,pad=0.02",
                              facecolor=COLORS['light_blue'], edgecolor=COLORS['dark_blue'], linewidth=0.8)
        ax1.add_patch(rect)
        ax1.text(1.2, 5.05 - i*0.7, rec, ha='center', va='center', fontsize=6.5)
    
    ax1.text(1.2, 0.5, '共2357万条', ha='center', fontsize=7, style='italic', color='#666')
    
    # 箭头
    ax1.annotate('', xy=(4.8, 3), xytext=(2.5, 3),
                arrowprops=dict(arrowstyle='->', color='#333', lw=2))
    ax1.text(3.65, 3.4, '全部传输', ha='center', fontsize=7, color='#666')
    
    # Reduce
    rect = FancyBboxPatch((4.6, 1.8), 1.2, 2.4, boxstyle="round,pad=0.05",
                          facecolor=COLORS['orange'], edgecolor='#333', linewidth=1.2)
    ax1.add_patch(rect)
    ax1.text(5.2, 3, 'Reduce', ha='center', va='center', fontsize=8, fontweight='bold')
    
    # ========== 右图：有Combiner ==========
    ax2 = axes[1]
    ax2.set_xlim(0, 6)
    ax2.set_ylim(0, 6)
    ax2.axis('off')
    ax2.set_title('(b) 有Combiner', fontsize=9, fontweight='bold', pad=5)
    
    # 左侧：Map输出（部分）
    ax2.text(0.9, 5.6, 'Map输出', ha='center', fontsize=8, fontweight='bold')
    for i, rec in enumerate(map_records[:4]):
        rect = FancyBboxPatch((0, 4.8 - i*0.7), 1.8, 0.55, boxstyle="round,pad=0.02",
                              facecolor=COLORS['light_blue'], edgecolor=COLORS['dark_blue'], linewidth=0.8)
        ax2.add_patch(rect)
        ax2.text(0.9, 5.05 - i*0.7, rec, ha='center', va='center', fontsize=6)
    ax2.text(0.9, 1.8, '...', ha='center', fontsize=8)
    
    # 箭头1: Map -> Combiner
    ax2.annotate('', xy=(2.1, 3.5), xytext=(1.9, 3.5),
                arrowprops=dict(arrowstyle='->', color='#333', lw=1.2))
    
    # Combiner
    rect = FancyBboxPatch((2.1, 2.2), 1.4, 2.6, boxstyle="round,pad=0.05",
                          facecolor=COLORS['green'], edgecolor='#333', linewidth=1.2)
    ax2.add_patch(rect)
    ax2.text(2.8, 3.8, 'Combiner', ha='center', va='center', fontsize=7, fontweight='bold')
    ax2.text(2.8, 3.2, '本地聚合', ha='center', va='center', fontsize=6, color='#333')
    
    # 箭头2: Combiner -> 聚合结果
    ax2.annotate('', xy=(3.7, 3.5), xytext=(3.5, 3.5),
                arrowprops=dict(arrowstyle='->', color='#333', lw=1.2))
    
    # 聚合后的记录
    combined = ['<1, (2,3; [0])>', '<2, (1,3; [0])>', '<3, (1,2; [0])>']
    ax2.text(4.8, 5.6, '聚合后', ha='center', fontsize=8, fontweight='bold')
    for i, rec in enumerate(combined):
        rect = FancyBboxPatch((3.7, 4.8 - i*0.8), 2.2, 0.6, boxstyle="round,pad=0.02",
                              facecolor=COLORS['light_green'], edgecolor=COLORS['dark_green'], linewidth=0.8)
        ax2.add_patch(rect)
        ax2.text(4.8, 5.1 - i*0.8, rec, ha='center', va='center', fontsize=6)
    
    # 优化效果标注
    ax2.text(3, 0.8, '减少46.1%传输量', ha='center', fontsize=8, 
             color=COLORS['dark_green'], fontweight='bold',
             bbox=dict(boxstyle='round,pad=0.3', facecolor='#e8f5e9', edgecolor=COLORS['dark_green']))
    
    plt.tight_layout()
    save_fig('fig5_combiner_optimization')


# ============================================================
# 图6：程序运行结果截图（模拟）
# ============================================================
def plot_figure6():
    """图6：程序运行结果展示"""
    fig, ax = plt.subplots(figsize=(SINGLE_COL_WIDTH, 2.8))
    ax.set_xlim(0, 10)
    ax.set_ylim(0, 8)
    ax.axis('off')
    
    # 模拟终端输出
    terminal_bg = FancyBboxPatch((0.2, 0.5), 9.6, 7, boxstyle="round,pad=0.05",
                                  facecolor='#1E1E1E', edgecolor='#555555', linewidth=1)
    ax.add_patch(terminal_bg)
    
    # 输出内容
    output_lines = [
        ('$ hdfs dfs -cat /output/part-r-00000', '#AAAAAA'),
        ('', 'white'),
        ('0    4 (3: [1, 2, 3]),5 (1: [1])', '#98C379'),
        ('1    6 (1: [5])', '#98C379'),
        ('2    3 (3: [0, 1, 4]),5 (1: [1])', '#98C379'),
        ('3    2 (3: [0, 1, 4]),5 (1: [1])', '#98C379'),
        ('4    0 (3: [1, 2, 3]),5 (1: [1])', '#98C379'),
        ('5    0 (1: [1]),2 (1: [1]),3 (1: [1]),4 (1: [1])', '#98C379'),
        ('6    1 (1: [5])', '#98C379'),
    ]
    
    y_pos = 7.0
    for line, color in output_lines:
        ax.text(0.5, y_pos, line, fontsize=6.5, color=color, 
                fontfamily='DejaVu Sans Mono', va='top')
        y_pos -= 0.7
    
    plt.tight_layout()
    save_fig('fig6_output_result')


# ============================================================
# 图7：执行时间曲线图
# ============================================================
def plot_figure7():
    """图7：各阶段执行时间分析"""
    fig, ax = plt.subplots(figsize=(SINGLE_COL_WIDTH, 2.5))
    
    # 使用条形图展示各阶段时间
    stages_detail = ['Map阶段', 'Reduce阶段', '总执行时间']
    times_detail = [45.07, 12.28, 57.35]
    
    colors = [COLORS['blue'], COLORS['orange'], COLORS['green']]
    
    bars = ax.barh(stages_detail, times_detail, color=colors, edgecolor='#333333', linewidth=0.8, height=0.6)
    
    # 添加数值标签
    for bar, time in zip(bars, times_detail):
        width = bar.get_width()
        ax.text(width + 1, bar.get_y() + bar.get_height()/2, f'{time:.2f}s',
                ha='left', va='center', fontsize=8)
    
    ax.set_xlabel('执行时间 (秒)', fontsize=9)
    ax.set_xlim(0, 70)
    
    # 添加CPU时间参考线
    ax.axvline(x=61.59, color=COLORS['red'], linestyle='--', linewidth=1, label='CPU时间: 61.59s')
    ax.legend(loc='lower right', fontsize=7)
    
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)
    
    plt.tight_layout()
    save_fig('fig7_execution_time')


# ============================================================
# 图8：Combiner优化效果对比柱状图
# ============================================================
def plot_figure8():
    """图8：Combiner优化效果对比"""
    fig, ax = plt.subplots(figsize=(SINGLE_COL_WIDTH, 2.8))
    
    # 数据
    categories = ['Map输出', 'Combiner\n输出', 'Reduce\n输入']
    values = [23570682, 29022673, 12715792]
    values_million = [v / 1000000 for v in values]
    
    colors = [COLORS['blue'], COLORS['green'], COLORS['orange']]
    
    x = np.arange(len(categories))
    bars = ax.bar(x, values_million, color=colors, edgecolor='#333333', linewidth=0.8, width=0.6)
    
    # 添加数值标签
    for bar, val, val_m in zip(bars, values, values_million):
        height = bar.get_height()
        ax.text(bar.get_x() + bar.get_width()/2, height + 0.5, 
                f'{val_m:.1f}M',
                ha='center', va='bottom', fontsize=8, fontweight='bold')
    
    # 添加优化比例标注
    ax.annotate('', xy=(2, values_million[2] + 2), xytext=(0, values_million[0] + 2),
                arrowprops=dict(arrowstyle='<->', color=COLORS['red'], lw=1.5))
    ax.text(1, values_million[0] + 4, '减少46.1%', ha='center', fontsize=8, 
            color=COLORS['red'], fontweight='bold')
    
    ax.set_xticks(x)
    ax.set_xticklabels(categories, fontsize=8)
    ax.set_ylabel('记录数 (百万条)', fontsize=9)
    ax.set_ylim(0, 35)
    
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)
    
    plt.tight_layout()
    save_fig('fig8_combiner_comparison')


# ============================================================
# 主函数：生成所有图表
# ============================================================
def main():
    """生成全部8张论文图表"""
    print("=" * 50)
    print("开始生成论文图表...")
    print("=" * 50)
    
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    plot_figure1()  # 社交网络好友推荐应用场景

    plot_figure5()  # Combiner优化示意图 (修复版)

    
    print("=" * 50)
    print("全部图表生成完成！")
    print(f"输出目录: {OUTPUT_DIR}")
    print("输出格式: PNG (300dpi) + PDF")
    print("=" * 50)


if __name__ == "__main__":
    main()


